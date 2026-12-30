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

//! Observes body polling and the original query registry across shared HTTP and HTTPS dispatch.

use super::*;
use axum::{
    body::{Bytes, to_bytes},
    http::{HeaderValue, Method, Request, header::HOST},
};
use futures::Stream;
use novarocks_http_access::{ForwardedPolicy, HttpRole};
use novarocks_query::{
    cancellation::QueryCancellationReason,
    session::{QuerySession, QuerySessionFactory, StatementSessionRequest},
    session_control::QueryControlService,
    session_error::{QueryServiceError, QueryServiceErrorKind},
    session_value::StatementSessionError,
};
use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::{Context, Poll},
    time::Duration,
};
use tower::ServiceExt;

struct ObservedBody {
    chunks: VecDeque<Bytes>,
    polls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}
impl Stream for ObservedBody {
    type Item = Result<Bytes, io::Error>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let count = self.polls.fetch_add(1, Ordering::SeqCst);
        assert!(
            count < 2,
            "body was polled after the chunk proving byte overflow"
        );
        Poll::Ready(self.chunks.pop_front().map(Ok))
    }
}
impl Drop for ObservedBody {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
#[tokio::test]
async fn byte_overflow_stops_polling_and_drops_the_original_body() {
    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let body = Body::from_stream(ObservedBody {
        chunks: [
            Bytes::from_static(b"a"),
            Bytes::from_static(b"bcd"),
            Bytes::from_static(b"unread"),
        ]
        .into(),
        polls: Arc::clone(&polls),
        dropped: Arc::clone(&dropped),
    });
    assert!(matches!(
        read_statement_body(body, QueryTextLimit::new(1).unwrap())
            .await
            .unwrap(),
        StatementBody::ByteLimitExceeded
    ));
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert!(dropped.load(Ordering::SeqCst));
}
#[tokio::test]
async fn body_bound_accepts_equality_and_zero_is_finite() {
    let read = read_statement_body(Body::from("\u{0800}"), QueryTextLimit::new(1).unwrap())
        .await
        .unwrap();
    assert!(matches!(read, StatementBody::Complete(text) if text == "\u{0800}"));
    let zero = QueryTextLimit::new(0).unwrap();
    assert!(
        matches!(read_statement_body(Body::empty(), zero).await.unwrap(), StatementBody::Complete(text) if text.is_empty())
    );
    assert!(matches!(
        read_statement_body(Body::from("x"), zero).await.unwrap(),
        StatementBody::ByteLimitExceeded
    ));
}
#[tokio::test]
async fn body_transport_and_utf8_failures_remain_http_rejections() {
    let limit = QueryTextLimit::new(8).unwrap();
    let invalid = read_statement_body(Body::from(vec![0xff]), limit)
        .await
        .unwrap_err();
    let response = invalid.into_response();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        to_bytes(response.into_body(), 1024).await.unwrap().as_ref(),
        b"SQL body must be UTF-8"
    );
    let body = Body::from_stream(futures::stream::once(async {
        Err::<Bytes, _>(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "original body reset",
        ))
    }));
    let error = read_statement_body(body, limit).await.unwrap_err();
    assert!(matches!(&error, BodyReadError::Transport(_)));
    let response = error.into_response();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let text =
        String::from_utf8(to_bytes(response.into_body(), 1024).await.unwrap().to_vec()).unwrap();
    assert_eq!(
        text,
        "Failed to buffer the request body: original body reset"
    );
}

struct RefuseWorkFactory(Arc<AtomicUsize>);
impl QuerySessionFactory for RefuseWorkFactory {
    fn check_client_registration(&self) -> Result<(), QueryServiceError> {
        Ok(())
    }

    fn open_statement_session(
        &self,
        _: StatementSessionRequest,
    ) -> Result<Arc<dyn QuerySession>, StatementSessionError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(StatementSessionError::Service(QueryServiceError::new(
            QueryServiceErrorKind::InvalidValue,
            "unexpected Session creation",
        )))
    }
    fn cancel_all(&self, _: QueryCancellationReason) {}
}
pub(crate) fn auth() -> Arc<dyn novarocks_http_access::Authenticator> {
    auth_with_policy(Arc::new(
        novarocks_access_control_rules::DefaultSystemAccessControl,
    ))
}

fn auth_with_policy(
    policy: Arc<dyn novarocks_access_control::SystemAccessControl>,
) -> Arc<dyn novarocks_http_access::Authenticator> {
    use novarocks_http_security::{
        PreparedAuthentication,
        config::{AuthenticationConfig, Mapping},
    };
    PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![novarocks_http_access::Method::Insecure],
        allow_insecure_http: true,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        oauth2: None,
        jwt: None,
        passwords: vec![],
        groups: None,
    })
    .unwrap()
    .with_access_control(policy)
    .start(1)
    .unwrap()
}

fn registry(opened: Arc<AtomicUsize>) -> Arc<TrinoQueryRegistry> {
    prepared_registry(Arc::new(RefuseWorkFactory(opened)), Duration::from_secs(60))
}

fn prepared_registry(
    factory: Arc<dyn QuerySessionFactory>,
    timeout: Duration,
) -> Arc<TrinoQueryRegistry> {
    let control = QueryControlService::new(Arc::new(
        novarocks_query::query_control::QueryApplicationControl::new(
            novarocks_cluster_types::testkit::coordinator_process_id(),
        ),
    ));
    TrinoQueryRegistry::new(
        tokio::runtime::Handle::current(),
        factory,
        control,
        timeout,
        crate::QueryInfoPage::Details,
    )
}
async fn json(response: Response) -> serde_json::Value {
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap()).unwrap()
}
fn queued_sql(entry: &crate::entry::QueryEntry, name: &str) -> std::sync::Weak<str> {
    let registered = entry.request.lock().unwrap();
    let request = &registered.as_ref().unwrap().request;
    Arc::downgrade(request.prepared_sql(name).unwrap())
}

async fn submit_for_test(state: &StatementState, headers: HeaderMap, body: Body) -> Response {
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let router = access
        .finish(routes(Arc::clone(&state.registry), state.limit, access))
        .layer(Extension(auth()));
    let mut request = Request::post(STATEMENT).body(body).unwrap();
    *request.headers_mut() = headers;
    router.oneshot(request).await.unwrap()
}

async fn submit_prepared(state: &StatementState, prepared: &'static str) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert("x-trino-user", HeaderValue::from_static("root"));
    headers.insert(HOST, HeaderValue::from_static("localhost:8080"));
    headers.insert(crate::prepared::HEADER, HeaderValue::from_static(prepared));
    submit_for_test(state, headers, Body::from("EXECUTE p")).await
}

fn endpoint(page: &serde_json::Value) -> (String, String, String) {
    let mut parts = page["nextUri"].as_str().unwrap().rsplit('/');
    let token = parts.next().unwrap().to_owned();
    let slug = parts.next().unwrap().to_owned();
    let id = parts.next().unwrap().to_owned();
    (id, slug, token)
}

#[tokio::test]
async fn extra_credentials_require_direct_or_trusted_forwarded_https_on_post() {
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = registry(Arc::clone(&opened));
    for (policy, tls, forwarded, expected) in [
        (
            ForwardedPolicy::Reject,
            false,
            false,
            StatusCode::BAD_REQUEST,
        ),
        (
            ForwardedPolicy::Reject,
            false,
            true,
            StatusCode::NOT_ACCEPTABLE,
        ),
        (ForwardedPolicy::Reject, true, false, StatusCode::OK),
        (ForwardedPolicy::Accept, false, true, StatusCode::OK),
    ] {
        let access = HttpAccess::primary(HttpRole::Coordinator, policy);
        let router = access
            .finish(routes(
                Arc::clone(&registry),
                QueryTextLimit::default(),
                access,
            ))
            .layer(Extension(auth()))
            .layer(Extension(novarocks_http_access::ConnectionFacts {
                peer: "127.0.0.1:4141".parse().unwrap(),
                tls,
            }));
        let mut request = Request::post(STATEMENT)
            .header(HOST, "localhost:18080")
            .header("x-trino-user", "root")
            .header("x-trino-extra-credential", "shop=private-marker");
        if forwarded {
            request = request.header("x-forwarded-proto", "https");
        }
        let response = router
            .oneshot(request.body(Body::from("SELECT 1")).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
        let body = std::str::from_utf8(&bytes).unwrap();
        assert!(!body.contains("private-marker"));
        if expected == StatusCode::OK {
            let page: serde_json::Value = serde_json::from_str(body).unwrap();
            assert!(page["nextUri"].as_str().unwrap().starts_with("https://"));
        }
    }
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    registry.finalize().await;
}

#[tokio::test]
async fn extra_credential_errors_follow_authentication_and_precede_impersonation_denial() {
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = registry(Arc::clone(&opened));
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Accept);
    let router = access
        .finish(routes(registry.clone(), QueryTextLimit::default(), access))
        .layer(Extension(auth()));
    let malformed = "token=private-marker%ZZ";
    let reserved = "internal$private-marker=x";
    let valid = "token=private-marker%2B";
    for (authenticated, scheme, extra, expected) in [
        (false, "https", malformed, StatusCode::UNAUTHORIZED),
        (true, "https", malformed, StatusCode::BAD_REQUEST),
        (true, "https", reserved, StatusCode::BAD_REQUEST),
        (true, "http", valid, StatusCode::BAD_REQUEST),
        (true, "https", valid, StatusCode::OK),
    ] {
        let mut request = Request::post(STATEMENT)
            .header(HOST, "internal:8080")
            .header("x-forwarded-proto", scheme)
            .header("x-trino-extra-credential", "unused=one")
            .header("x-trino-extra-credential", extra);
        if authenticated {
            request = request
                .header("x-trino-original-user", "alice")
                .header("x-trino-user", "bob");
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::from("SELECT 1")).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
        let body = std::str::from_utf8(&bytes).unwrap();
        assert!(!body.contains("private-marker"));
        if expected == StatusCode::OK {
            let result: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(result["stats"]["state"], "FAILED");
            assert_eq!(result["error"]["errorName"], "PERMISSION_DENIED");
            assert!(result.get("nextUri").is_none());
        }
    }
    let summary = registry.control().client_query_summary().unwrap();
    assert_eq!(summary.queued, 0);
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    registry.finalize().await;
}

#[tokio::test]
async fn https_continuation_uses_the_original_capability_and_frozen_http_origin() {
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = registry(Arc::clone(&opened));
    let local_access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let local = local_access
        .finish(routes(
            Arc::clone(&registry),
            QueryTextLimit::default(),
            local_access,
        ))
        .layer(Extension(auth()));
    let submission = Request::post(STATEMENT)
        .header(HOST, "localhost:18080")
        .header("x-trino-user", "root")
        .body(Body::from("SELECT 1"))
        .unwrap();
    let page = json(local.clone().oneshot(submission).await.unwrap()).await;
    let (id, slug, token) = endpoint(&page);
    let cursor = format!("/v1/statement/executing/{id}/{slug}/{token}");
    assert_eq!(
        page["nextUri"].as_str().unwrap(),
        format!("http://localhost:18080{cursor}")
    );
    let entry = registry.lookup(&id, &slug, token.parse().unwrap()).unwrap();
    let https = local.layer(Extension(novarocks_http_access::ConnectionFacts {
        peer: "127.0.0.1:4141".parse().unwrap(),
        tls: true,
    }));
    for method in [Method::GET, Method::HEAD, Method::DELETE] {
        let request = Request::builder()
            .method(method)
            .uri(cursor.replace(&slug, "unknown"))
            .header(HOST, "example.org")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            https.clone().oneshot(request).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        assert!(entry.request.lock().unwrap().is_some());
    }
    let touched = entry.delivery.lock().unwrap().activity;
    for method in [Method::GET, Method::HEAD, Method::DELETE] {
        let wrong_token = Request::builder()
            .method(method)
            .uri(format!("/v1/statement/executing/{id}/{slug}/1"))
            .header(HOST, "example.org")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            https.clone().oneshot(wrong_token).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        assert!(entry.request.lock().unwrap().is_some());
        assert_eq!(entry.delivery.lock().unwrap().activity, touched);
    }
    let request = Request::get(cursor)
        .header(HOST, "localhost:18080")
        .body(Body::empty())
        .unwrap();
    let result = json(https.oneshot(request).await.unwrap()).await;
    assert_eq!(result["infoUri"], page["infoUri"]);
    assert_eq!(result["id"], id);
    assert!(result.get("error").is_some()); // The test factory refuses Work after claiming it.
    assert_eq!(opened.load(Ordering::SeqCst), 1);
    registry.finalize().await;
}

#[tokio::test]
async fn submission_access_is_decided_without_polling_a_denied_body() {
    let registry = registry(Arc::new(AtomicUsize::new(0)));
    let local_access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let local = local_access
        .finish(routes(
            Arc::clone(&registry),
            QueryTextLimit::default(),
            local_access,
        ))
        .layer(Extension(auth()));

    for (router, authority, user, expected) in [
        (local.clone(), "bad@host", "root", StatusCode::BAD_REQUEST),
        (local.clone(), "localhost", "", StatusCode::UNAUTHORIZED),
    ] {
        let polls = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let body = Body::from_stream(ObservedBody {
            chunks: [Bytes::from_static(b"SELECT 1")].into(),
            polls: Arc::clone(&polls),
            dropped: Arc::clone(&dropped),
        });
        let request = Request::post(STATEMENT)
            .header(HOST, authority)
            .header("x-trino-user", user)
            .body(body)
            .unwrap();
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), expected);
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        assert!(dropped.load(Ordering::SeqCst));
    }

    let request = Request::post(STATEMENT)
        .header(HOST, "localhost")
        .header("x-trino-user", "root")
        .body(Body::from("SELECT 1"))
        .unwrap();
    let result = json(local.oneshot(request).await.unwrap()).await;
    assert!(
        result["nextUri"]
            .as_str()
            .unwrap()
            .starts_with("http://localhost/v1/statement/executing/")
    );
    registry.finalize().await;
}

#[tokio::test]
async fn prepared_post_rejects_bad_syntax_and_cancellation_releases_queued_sql() {
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = registry(Arc::clone(&opened));
    let state = StatementState {
        registry: Arc::clone(&registry),
        limit: QueryTextLimit::default(),
    };
    let malformed = submit_prepared(&state, "p=SELECT+)").await;
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);

    let queued = json(submit_prepared(&state, "p=SELECT+1").await).await;
    let (id, slug, token) = endpoint(&queued);
    let entry = registry.lookup(&id, &slug, token.parse().unwrap()).unwrap();
    let sql = queued_sql(&entry, "p");
    assert_eq!(sql.upgrade().unwrap().as_ref(), "SELECT 1");
    assert_eq!(opened.load(Ordering::SeqCst), 0);

    let status = cancel(State(Arc::clone(&registry)), Path((id, slug, token))).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(entry.request.lock().unwrap().is_none());
    assert!(sql.upgrade().is_none());
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    registry.finalize().await;
}

pub(crate) struct ClaimedSubmission {
    pub(crate) identity: Arc<novarocks_query::identity::StatementIdentity>,
    pub(crate) inputs: novarocks_query::session::StatementSelectionInputs,
    prepared: Option<novarocks_query::session_value::PreparedStatementDefinition>,
}

#[derive(Default)]
pub(crate) struct ObserveSubmissionFactory(std::sync::Mutex<Option<ClaimedSubmission>>);

impl ObserveSubmissionFactory {
    pub(crate) fn take(&self) -> ClaimedSubmission {
        self.0.lock().unwrap().take().unwrap()
    }
}

impl QuerySessionFactory for ObserveSubmissionFactory {
    fn check_client_registration(&self) -> Result<(), QueryServiceError> {
        Ok(())
    }

    fn open_statement_session(
        &self,
        mut request: StatementSessionRequest,
    ) -> Result<Arc<dyn QuerySession>, StatementSessionError> {
        let inputs = request.take_selection_inputs();
        let (_, identity, session) = request.into_parts();
        *self.0.lock().unwrap() = Some(ClaimedSubmission {
            identity,
            inputs,
            prepared: session.prepared_statements().get("p").cloned(),
        });
        Err(StatementSessionError::Service(QueryServiceError::new(
            QueryServiceErrorKind::InvalidValue,
            "Test session construction stops after borrowing its exact definition",
        )))
    }

    fn cancel_all(&self, _: QueryCancellationReason) {}
}

#[tokio::test]
async fn prepared_first_get_preserves_the_original_sql_until_its_last_alias_drops() {
    let observer = Arc::new(ObserveSubmissionFactory::default());
    let registry = prepared_registry(observer.clone(), Duration::from_secs(60));
    let state = StatementState {
        registry: Arc::clone(&registry),
        limit: QueryTextLimit::default(),
    };
    let queued = json(submit_prepared(&state, "p=SELECT+1,other=SELECT+2").await).await;
    let (id, slug, token) = endpoint(&queued);
    let entry = registry.lookup(&id, &slug, token.parse().unwrap()).unwrap();
    let sql = queued_sql(&entry, "p");
    let other_sql = queued_sql(&entry, "other");
    assert!(observer.0.lock().unwrap().is_none());
    let failed =
        json(next(State(Arc::clone(&registry)), None, Path((id, slug, token))).await).await;
    assert!(failed.get("error").is_some());
    registry.finalize().await;
    assert!(entry.request.lock().unwrap().is_none());
    assert!(other_sql.upgrade().is_none());
    let selected = observer.take().prepared.unwrap();
    assert!(Arc::ptr_eq(&sql.upgrade().unwrap(), selected.sql()));
    assert_eq!(selected.sql().as_ref(), "SELECT 1");
    drop(selected);
    assert!(sql.upgrade().is_none());
}

#[tokio::test(start_paused = true)]
async fn prepared_post_expiry_releases_queued_sql_with_an_old_lookup() {
    let opened = Arc::new(AtomicUsize::new(0));
    let timeout = Duration::from_secs(60);
    let registry = prepared_registry(Arc::new(RefuseWorkFactory(Arc::clone(&opened))), timeout);
    let state = StatementState {
        registry: Arc::clone(&registry),
        limit: QueryTextLimit::default(),
    };
    let queued = json(submit_prepared(&state, "p=SELECT+1").await).await;
    let (id, slug, token) = endpoint(&queued);
    let entry = registry.lookup(&id, &slug, token.parse().unwrap()).unwrap();
    let sql = queued_sql(&entry, "p");
    tokio::time::advance(2 * timeout).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while entry.request.lock().unwrap().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the original registry timer has not expired its queued request");
    assert!(sql.upgrade().is_none());
    assert_eq!(
        registry.get(&entry, 0).await.err(),
        Some(crate::delivery::GetError::Status(StatusCode::NOT_FOUND))
    );
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    let timer = entry.timer.lock().unwrap().take();
    if let Some(timer) = timer {
        timer.await.unwrap();
    }
    registry.finalize().await;
}

#[tokio::test]
async fn logical_and_byte_oversize_share_registered_error_35_without_opening_a_session() {
    for (text, limit) in [("xx", 1), ("xxxx", 1), ("😀x", 2), ("x", 0)] {
        let opened = Arc::new(AtomicUsize::new(0));
        let registry = registry(Arc::clone(&opened));
        let mut headers = HeaderMap::new();
        headers.insert("x-trino-user", HeaderValue::from_static("root"));
        headers.insert(HOST, HeaderValue::from_static("localhost:8080"));
        let first = json(
            submit_for_test(
                &StatementState {
                    registry: Arc::clone(&registry),
                    limit: QueryTextLimit::new(limit).unwrap(),
                },
                headers,
                Body::from(text),
            )
            .await,
        )
        .await;
        assert!(
            first.get("error").is_none(),
            "registration must precede deferred failure"
        );
        let uri = first["nextUri"].as_str().unwrap();
        let mut parts = uri.rsplit('/');
        let token = parts.next().unwrap().to_owned();
        let slug = parts.next().unwrap().to_owned();
        let id = parts.next().unwrap().to_owned();
        let failed = json(
            next(
                State(Arc::clone(&registry)),
                None,
                Path((id.clone(), slug, token)),
            )
            .await,
        )
        .await;
        registry.finalize().await;
        assert_eq!(failed["id"], id);
        assert_eq!(failed["error"]["errorCode"], 35, "{text:?}");
        assert_eq!(failed["error"]["errorName"], "QUERY_TEXT_TOO_LARGE");
        assert_eq!(failed["error"]["errorType"], "USER_ERROR");
        assert!(failed.get("nextUri").is_none());
        assert_eq!(opened.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn original_info_uri_uses_current_authenticated_viewer() {
    use novarocks_query::query_control::{
        ClientQueryHistoryConfig, ClientQueryTime, QueryApplicationControl,
    };

    let control = QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig::default(),
        ),
    ));
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = TrinoQueryRegistry::new(
        tokio::runtime::Handle::current(),
        Arc::new(RefuseWorkFactory(Arc::clone(&opened))),
        control.clone(),
        Duration::from_secs(60),
        crate::QueryInfoPage::Details,
    );
    let local_access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let local = local_access
        .finish(routes(registry, QueryTextLimit::default(), local_access))
        .layer(Extension(auth()));

    let submitted = Request::post(STATEMENT)
        .header(HOST, "localhost:18080")
        .header("x-trino-user", "root")
        .body(Body::from("SELECT 1492"))
        .unwrap();
    let page = json(local.clone().oneshot(submitted).await.unwrap()).await;
    let uri = page["infoUri"].as_str().expect("the original link");
    assert!(uri.starts_with("http://localhost:18080/v1/query/"));
    let request = |uri: &str, principal: Option<&str>| {
        let mut request = Request::get(uri).header(HOST, "localhost:18080");
        if let Some(principal) = principal {
            request = request.header("x-trino-user", principal);
        }
        request.body(Body::empty()).unwrap()
    };

    let response = local
        .clone()
        .oneshot(request(uri, Some("another")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    for principal in [None, Some("")] {
        let response = local
            .clone()
            .oneshot(request(uri, principal))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    let other = control.mint_client_query_id();
    let other_uri = format!("/v1/query/{}", other.as_str());
    control
        .register_client_query(
            other,
            novarocks_query::identity::StatementIdentity::declared("another").unwrap(),
            Default::default(),
            None,
            ClientQueryTime::now(),
        )
        .unwrap();
    let response = local
        .clone()
        .oneshot(request(&other_uri, Some("root")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let missing = format!("/v1/query/{}", control.mint_client_query_id().as_str());
    let response = local
        .clone()
        .oneshot(request(&missing, Some("root")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::GONE);

    let pruned_uri = format!("{uri}?pruned=true");
    let pruned = json(
        local
            .clone()
            .oneshot(request(&pruned_uri, Some("root")))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(pruned["queryId"], page["id"]);
    assert_eq!(pruned["pruned"], true);
    assert_eq!(pruned["state"], "QUEUED");
    assert!(pruned["nova"].get("executions").is_none());

    let detail = json(local.oneshot(request(uri, Some("root"))).await.unwrap()).await;
    assert_eq!(detail["queryId"], page["id"]);
    assert_eq!(detail["query"], "SELECT 1492");
    assert_eq!(detail["pruned"], false);
    assert!(
        detail["queryStats"]["createTime"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(detail["nova"]["observation"]["state"], "running");
    assert_eq!(opened.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn detail_encoding_does_not_require_funding_or_withdraw_the_statement() {
    use novarocks_query::query_control::ClientQueryTime;

    let registry = registry(Arc::new(AtomicUsize::new(0)));
    let control = registry.control().clone();
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let local = access
        .finish(routes(registry, QueryTextLimit::default(), access))
        .layer(Extension(auth()));
    let id = control.mint_client_query_id();
    let uri = format!("/v1/query/{}", id.as_str());
    let registration = control
        .register_client_query(
            id,
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            Default::default(),
            None,
            ClientQueryTime::now(),
        )
        .unwrap();
    let request = Request::get(&uri)
        .header(HOST, "localhost:18080")
        .header("x-trino-user", "root")
        .body(Body::empty())
        .unwrap();
    let response = local.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let detail = json(response).await;
    assert_eq!(detail["queryId"], registration.id().as_str());
    assert_eq!(detail["state"], "QUEUED");
    assert!(control.withdraw_client_query(&registration));
}

#[tokio::test]
async fn management_routes_use_the_original_query_without_opening_a_session() {
    use novarocks_query::query_control::{ClientQueryHistoryConfig, QueryApplicationControl};

    let control = QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig::default(),
        ),
    ));
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = TrinoQueryRegistry::new(
        tokio::runtime::Handle::current(),
        Arc::new(RefuseWorkFactory(Arc::clone(&opened))),
        control,
        Duration::from_secs(60),
        crate::QueryInfoPage::Details,
    );
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let local = access
        .finish(routes(
            Arc::clone(&registry),
            QueryTextLimit::default(),
            access,
        ))
        .layer(Extension(auth()));
    for (method, code, name, accepted) in [
        (
            Method::PUT,
            38,
            "ADMINISTRATIVELY_KILLED",
            StatusCode::ACCEPTED,
        ),
        (Method::DELETE, 3, "USER_CANCELED", StatusCode::NO_CONTENT),
    ] {
        let submission = Request::post(STATEMENT)
            .header(HOST, "localhost:18080")
            .header("x-trino-user", "root")
            .body(Body::from("SELECT 1"))
            .unwrap();
        let page = json(local.clone().oneshot(submission).await.unwrap()).await;
        let id = page["id"].as_str().unwrap();
        let request = |target: &str, host: &str, user: &str| {
            let suffix = if method == Method::PUT { "/killed" } else { "" };
            Request::builder()
                .method(method.clone())
                .uri(format!("/v1/query/{target}{suffix}"))
                .header(HOST, host)
                .header("x-trino-user", user)
                .body(Body::from("  stop π\n"))
                .unwrap()
        };
        let mut denied = request(id, "localhost", "operator");
        denied
            .headers_mut()
            .insert("x-trino-original-user", "root".parse().unwrap());
        assert_eq!(
            local.clone().oneshot(denied).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        // The default query policy permits cross-user management. Report
        // the effective caller even when the target belongs to someone else.
        for (router, target, host, user, expected) in [
            (
                &local,
                "Bad_ID",
                "localhost",
                "root",
                StatusCode::BAD_REQUEST,
            ),
            (
                &local,
                "missing",
                "localhost",
                "root",
                if method == Method::PUT {
                    StatusCode::GONE
                } else {
                    StatusCode::NO_CONTENT
                },
            ),
            (&local, id, "localhost", "operator", accepted),
        ] {
            let response = router
                .clone()
                .oneshot(request(target, host, user))
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                expected,
                "{method} {target} {host} {user}"
            );
        }
        let get = Request::get(page["nextUri"].as_str().unwrap())
            .header(HOST, "localhost:18080")
            .body(Body::empty())
            .unwrap();
        let terminal = json(local.clone().oneshot(get).await.unwrap()).await;
        assert_eq!(terminal["id"], id);
        assert_eq!(terminal["error"]["errorCode"], code);
        assert_eq!(terminal["error"]["errorName"], name);
        let message = terminal["error"]["message"].as_str().unwrap();
        assert!(message.contains("operator"), "{message}");
        if method == Method::PUT {
            assert!(message.ends_with("Message:   stop π\n"), "{message:?}");
        }
        let repeated = local
            .clone()
            .oneshot(request(id, "localhost", "root"))
            .await
            .unwrap();
        assert_eq!(
            repeated.status(),
            if method == Method::PUT {
                StatusCode::CONFLICT
            } else {
                StatusCode::NO_CONTENT
            }
        );
    }
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    registry.finalize().await;
}

#[tokio::test]
async fn head_and_submit_select_the_transport_and_denials_never_register() {
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = registry(Arc::clone(&opened));
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Accept);
    let router = access
        .finish(routes(registry.clone(), QueryTextLimit::default(), access))
        .layer(Extension(auth()));
    for (user, status) in [
        (None, StatusCode::UNAUTHORIZED),
        (Some("alice"), StatusCode::OK),
    ] {
        let mut request = Request::head(STATEMENT).header(HOST, "db.example");
        if let Some(name) = user {
            request = request.header("x-trino-user", name);
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        assert!(to_bytes(response.into_body(), 0).await.unwrap().is_empty());
    }
    let request = Request::post(STATEMENT)
        .header(HOST, "internal:8080")
        .header("x-forwarded-proto", "https")
        .header("x-forwarded-host", "db.example")
        .header("x-forwarded-prefix", "/lake")
        .header("x-trino-original-user", "alice")
        .header("x-trino-user", "bob")
        .body(Body::from("SELECT 1"))
        .unwrap();
    let result = json(router.clone().oneshot(request).await.unwrap()).await;
    assert_eq!(result["error"]["errorName"], "PERMISSION_DENIED");
    assert!(result.get("nextUri").is_none());
    let info = result["infoUri"]
        .as_str()
        .unwrap()
        .strip_prefix("https://db.example/lake")
        .unwrap();
    let detail = Request::get(info)
        .header(HOST, "db.example")
        .header("x-trino-user", "bob")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        router.oneshot(detail).await.unwrap().status(),
        StatusCode::GONE
    );
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    registry.finalize().await;
}

#[tokio::test]
async fn submitting_with_password_freezes_groups_before_the_first_claim() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use novarocks_http_access::Authenticator;
    use novarocks_http_security::{PreparedAuthentication, config::*};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("users");
    let group_path = dir.path().join("groups");
    std::fs::write(
        &path,
        "alice:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa\n",
    )
    .unwrap();
    std::fs::write(&group_path, "analysts:alice\n").unwrap();
    let role = PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![novarocks_http_access::Method::Password],
        allow_insecure_http: false,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        oauth2: None,
        jwt: None,
        passwords: vec![
            PasswordFile {
                path,
                refresh: Duration::from_secs(60),
                cache_size: 1,
            }
            .into(),
        ],
        groups: Some(
            GroupFile {
                path: group_path.clone(),
                refresh: Duration::from_millis(1),
                case: GroupCase::Keep,
            }
            .into(),
        ),
    })
    .unwrap()
    .start(1)
    .unwrap();
    let auth: Arc<dyn Authenticator> = role.clone();
    let registry = registry(Arc::new(AtomicUsize::new(0)));
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Accept);
    let router = access
        .finish(routes(registry.clone(), QueryTextLimit::default(), access))
        .layer(Extension(auth));
    let request = |method, scheme: &str| {
        Request::builder()
            .method(method)
            .uri(STATEMENT)
            .header(HOST, "internal:8080")
            .header("x-forwarded-proto", scheme)
            .header("x-forwarded-host", "gateway.example")
            .header(
                "authorization",
                format!("Basic {}", STANDARD.encode("alice:user123")),
            )
            .body(Body::from("SELECT current_groups()"))
            .unwrap()
    };
    assert_eq!(
        router
            .clone()
            .oneshot(request(Method::HEAD, "http"))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        router
            .clone()
            .oneshot(request(Method::HEAD, "https"))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let mut admitted = vec![];
    for group in ["analysts", "operators"] {
        std::fs::write(&group_path, format!("{group}:alice\n")).unwrap();
        tokio::time::sleep(Duration::from_millis(4)).await;
        let result = json(
            router
                .clone()
                .oneshot(request(Method::POST, "https"))
                .await
                .unwrap(),
        )
        .await;
        assert!(
            result["nextUri"]
                .as_str()
                .unwrap()
                .starts_with("https://gateway.example/")
        );
        let (id, slug, token) = endpoint(&result);
        admitted.push(registry.lookup(&id, &slug, token.parse().unwrap()).unwrap());
    }
    for (entry, expected) in admitted.iter().zip(["analysts", "operators"]) {
        let identity = entry
            .request
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .request
            .identity();
        assert!(identity.credentials_verified() && identity.secure);
        assert_eq!(identity.groups(), [expected]);
    }
    registry.finalize().await;
    role.shutdown().await;
}

#[tokio::test]
async fn independent_query_requests_recheck_the_owner_after_authorization_waits() {
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_query::identity::StatementIdentity;
    use novarocks_query::query_control::{
        ClientQueryConclusion, ClientQueryHistoryConfig, QueryApplicationControl,
    };
    let control = QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig {
                max_history: 0,
                min_expire_age: Duration::from_secs(60),
                ..Default::default()
            },
        ),
    ));
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = TrinoQueryRegistry::new(
        tokio::runtime::Handle::current(),
        Arc::new(RefuseWorkFactory(opened.clone())),
        control,
        Duration::from_secs(60),
        crate::QueryInfoPage::Details,
    );
    let control = registry.control();
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let policy = Arc::new(TestPolicy::default());
    let router = access
        .finish(routes(registry.clone(), QueryTextLimit::default(), access))
        .layer(Extension(auth_with_policy(policy.clone())));
    let post = || {
        control
            .register_client_query(
                control.mint_client_query_id(),
                StatementIdentity::declared("alice").unwrap(),
                Default::default(),
                None,
                ClientQueryTime::now(),
            )
            .unwrap()
    };
    let request = |method: Method, target: &str| {
        let suffix = if method == Method::PUT { "/killed" } else { "" };
        router.clone().oneshot(
            Request::builder()
                .method(method)
                .uri(format!("/v1/query/{target}{suffix}"))
                .header(HOST, "localhost")
                .header("x-trino-user", "bob")
                .body(Body::from("stop"))
                .unwrap(),
        )
    };
    let view = Call::System(SystemAction::ViewQueryOwnedBy("alice".into()));
    let kill = Call::System(SystemAction::KillQueryOwnedBy("alice".into()));
    for (method, call, retained, expired) in [
        (Method::GET, view.clone(), StatusCode::OK, StatusCode::GONE),
        (Method::HEAD, view, StatusCode::OK, StatusCode::GONE),
        (
            Method::DELETE,
            kill.clone(),
            StatusCode::NO_CONTENT,
            StatusCode::NO_CONTENT,
        ),
        (Method::PUT, kill, StatusCode::CONFLICT, StatusCode::GONE),
    ] {
        for (evict, status) in [(false, retained), (true, expired)] {
            let target = post();
            let id = target.id().as_str();
            let (entered, release) = policy.suspend(call.clone());
            let (response, ()) = tokio::join!(request(method.clone(), id), async {
                entered.await.unwrap();
                let other = post();
                for item in [&target, &other] {
                    assert_eq!(
                        control.settle_client_query(
                            item,
                            ClientQueryConclusion::Finished,
                            ClientQueryTime::now()
                        ),
                        Some(ClientQueryConclusion::Finished)
                    );
                }
                if evict {
                    control.evict_client_query_history(
                        std::time::Instant::now() + Duration::from_secs(61),
                    );
                }
                release.send(Ok(())).unwrap();
            });
            assert_eq!(response.unwrap().status(), status);
        }
    }
    let target = post();
    let id = target.id().as_str();
    policy.decide(|_, call| match call {
        Call::System(SystemAction::KillQueryOwnedBy(_)) => Err(AccessError::Denied("kill".into())),
        _ => Ok(()),
    });
    assert_eq!(
        request(Method::GET, id).await.unwrap().status(),
        StatusCode::OK
    );
    for method in [Method::PUT, Method::DELETE] {
        assert_eq!(
            request(method, id).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    policy.decide(|_, call| match call {
        Call::System(SystemAction::SetUser { .. }) => Ok(()),
        _ => Err(AccessError::SourceUnavailable("offline".into())),
    });
    for method in [Method::GET, Method::PUT, Method::DELETE] {
        assert_eq!(
            request(method, id).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
    assert!(control.client_query_cancellation(&target).is_none());
    policy.decide(|_, call| match call {
        Call::System(SystemAction::ViewQueryOwnedBy(_)) => Err(AccessError::Denied("view".into())),
        _ => Ok(()),
    });
    assert_eq!(
        request(Method::GET, id).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request(Method::PUT, id).await.unwrap().status(),
        StatusCode::ACCEPTED
    );
    let Some(novarocks_query::query_control::ClientQueryCancellation::Management(receipt)) =
        control.client_query_cancellation(&target)
    else {
        panic!("expected original management cancellation")
    };
    assert_eq!(receipt.user(), "bob");
    assert_eq!(receipt.message(), Some("stop"));
    control.settle_client_query(
        &target,
        ClientQueryConclusion::Finished,
        ClientQueryTime::now(),
    );
    assert_eq!(
        request(Method::GET, id).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    registry.finalize().await;
}

#[tokio::test]
async fn execute_is_decided_once_at_claim_and_terminal_replay_uses_the_original_slug() {
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    let fixture = crate::fixtures::Fixture::new(false, true, Duration::from_secs(60));
    let registry = &fixture.registry;
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let policy = Arc::new(TestPolicy::default());
    let router = access
        .finish(routes(registry.clone(), QueryTextLimit::default(), access))
        .layer(Extension(auth_with_policy(policy.clone())));
    let set = |allow: bool| {
        policy.decide(move |_, call| match call {
            Call::System(SystemAction::ExecuteQuery(_)) if !allow => {
                Err(AccessError::Denied("execute".into()))
            }
            _ => Ok(()),
        })
    };
    for (index, case) in ["deny", "allow", "cancel", "id", "slug", "offline"]
        .into_iter()
        .enumerate()
    {
        set(case != "allow");
        let submit = Request::post(STATEMENT)
            .header(HOST, "localhost")
            .header("x-trino-user", "root")
            .body(Body::from("PREPARE p FROM SELECT 17"))
            .unwrap();
        let page = json(router.clone().oneshot(submit).await.unwrap()).await;
        let (id, slug, token) = endpoint(&page);
        let cursor = format!("/v1/statement/executing/{id}/{slug}/{token}");
        let call = Call::System(SystemAction::ExecuteQuery(id.clone()));
        let count = || policy.calls().iter().filter(|(_, c)| c == &call).count();
        let continuation = |method| {
            router.clone().oneshot(
                Request::builder()
                    .uri(cursor.as_str())
                    .method(method)
                    .header(HOST, "localhost")
                    .body(Body::empty())
                    .unwrap(),
            )
        };
        let _ = continuation(Method::HEAD).await.unwrap();
        assert_eq!(count(), 0);
        let before = policy.calls().len();
        set(case == "allow");
        if case == "cancel" {
            assert_eq!(
                continuation(Method::DELETE).await.unwrap().status(),
                StatusCode::NO_CONTENT
            );
            assert_eq!(count(), 0);
            continue;
        }
        if matches!(case, "id" | "slug" | "offline") {
            let (entered, mut release) = policy.suspend(call.clone());
            let (response, ()) = tokio::join!(continuation(Method::GET), async {
                entered.await.unwrap();
                if case == "offline" {
                    release
                        .send(Err(AccessError::SourceUnavailable("offline".into())))
                        .unwrap();
                } else {
                    let cancel = if case == "id" {
                        let request = Request::delete(format!("/v1/query/{id}"))
                            .header(HOST, "localhost")
                            .header("x-trino-user", "root")
                            .body(Body::empty())
                            .unwrap();
                        router.clone().oneshot(request).await.unwrap()
                    } else {
                        continuation(Method::DELETE).await.unwrap()
                    };
                    assert_eq!(cancel.status(), StatusCode::NO_CONTENT);
                    release.closed().await;
                }
            });
            let response = response.unwrap();
            if case == "offline" {
                let failed = json(response).await;
                assert_ne!(failed["error"]["errorCode"], 4);
                assert!(failed["error"].is_object());
            }
            assert_eq!(count(), 1);
            continue;
        }
        let terminal = json(continuation(Method::GET).await.unwrap()).await;
        assert_eq!(terminal.get("nextUri"), None);
        if case == "deny" {
            assert_eq!(terminal["error"]["errorCode"], 4);
            assert_eq!(terminal["error"]["errorName"], "PERMISSION_DENIED");
            assert_eq!(terminal["error"]["errorType"], "USER_ERROR");
        } else {
            assert_eq!(terminal["updateType"], "PREPARE");
        }
        set(case != "allow");
        let replay = json(continuation(Method::GET).await.unwrap()).await;
        assert_eq!(terminal, replay);
        assert_eq!(count(), 1);
        assert_eq!(policy.calls().len(), before + 1);
        assert_eq!(
            registry
                .control()
                .client_query_history_status()
                .unwrap()
                .rows,
            index + 1
        );
    }
    registry.finalize().await;
}

#[tokio::test]
async fn authenticated_and_declared_callers_share_only_effective_user_query_rights() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_http_security::{PreparedAuthentication, config::*};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("passwords");
    std::fs::write(
        &path,
        "alice:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa\n",
    )
    .unwrap();
    let policy = Arc::new(TestPolicy::default());
    let role = PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![novarocks_http_access::Method::Password],
        allow_insecure_http: true,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        oauth2: None,
        jwt: None,
        groups: None,
        passwords: vec![
            PasswordFile {
                path,
                refresh: Duration::from_secs(60),
                cache_size: 1,
            }
            .into(),
        ],
    })
    .unwrap()
    .with_access_control(policy.clone())
    .start(1)
    .unwrap();
    let auth: Arc<dyn novarocks_http_access::Authenticator> = role.clone();
    let registry = registry(Arc::new(AtomicUsize::new(0)));
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let router = access
        .finish(routes(registry.clone(), QueryTextLimit::default(), access))
        .layer(Extension(auth));
    let submit = async |user: &str| {
        let request = Request::post(STATEMENT)
            .header(HOST, "localhost")
            .header("x-trino-user", user)
            .body(Body::from("SELECT 1"))
            .unwrap();
        let page = json(router.clone().oneshot(request).await.unwrap()).await;
        page["id"].as_str().unwrap().to_owned()
    };
    let own = submit("alice").await;
    for secure in [false, true] {
        let id = submit("bob").await;
        let request = async |method: Method, target: &str| {
            let suffix = if method == Method::PUT { "/killed" } else { "" };
            let mut request = Request::builder()
                .method(method)
                .uri(format!("/v1/query/{target}{suffix}"))
                .header(HOST, "localhost")
                .header("x-trino-user", "alice");
            if secure {
                request = request
                    .header(
                        "authorization",
                        format!("Basic {}", STANDARD.encode("alice:user123")),
                    )
                    .extension(novarocks_http_access::ConnectionFacts {
                        peer: "127.0.0.1:4141".parse().unwrap(),
                        tls: true,
                    });
            }
            router
                .clone()
                .oneshot(request.body(Body::from("stop")).unwrap())
                .await
                .unwrap()
                .status()
        };
        policy.decide(|_, call| match call {
            Call::System(SystemAction::KillQueryOwnedBy(_)) => {
                Err(AccessError::Denied("kill".into()))
            }
            _ => Ok(()),
        });
        assert_eq!(request(Method::GET, &id).await, StatusCode::OK);
        assert_eq!(request(Method::PUT, &id).await, StatusCode::FORBIDDEN);
        assert_eq!(request(Method::DELETE, &id).await, StatusCode::FORBIDDEN);
        policy.decide(|_, call| match call {
            Call::System(SystemAction::ViewQueryOwnedBy(_)) => {
                Err(AccessError::Denied("view".into()))
            }
            _ => Ok(()),
        });
        assert_eq!(request(Method::GET, &own).await, StatusCode::OK);
        assert_eq!(request(Method::GET, &id).await, StatusCode::FORBIDDEN);
        assert_eq!(request(Method::PUT, &id).await, StatusCode::ACCEPTED);
        let other = submit("bob").await;
        assert_eq!(
            request(Method::DELETE, &other).await,
            StatusCode::NO_CONTENT
        );
    }
    registry.finalize().await;
    role.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_parked_get_receives_the_transport_interrupt_when_its_result_is_unavailable() {
    use crate::fixtures::{Fixture, OutputMode};
    use novarocks_query::execution_error::QueryFailureReason;

    let fixture = Fixture::configured(
        true,
        true,
        OutputMode::Failure(QueryFailureReason::ResultProtocol),
        Duration::from_secs(60),
        None,
    );
    let (entry, _) = fixture.register();
    let marker = ResultRequest::default();
    let request = next(
        State(fixture.registry.clone()),
        Some(Extension(marker.clone())),
        Path((entry.id.to_string(), entry.uris.slug(0), "0".into())),
    );
    tokio::pin!(request);
    assert!(futures::poll!(&mut request).is_pending());
    assert!(marker.registered());
    fixture.started().await;
    fixture.registry.begin_drain();
    fixture.registry.close_result_requests();
    let decision = entry.registration().decision().unwrap();
    assert!(decision.protocol_fail(fixture.captured().selected_error.unwrap()));
    let cut = tokio::time::Instant::now();
    let ((), response) = tokio::join!(fixture.registry.drain_readers(cut), request);
    assert!(
        response
            .extensions()
            .get::<InterruptResultRequest>()
            .is_some()
    );
    assert_eq!(tokio::time::Instant::now(), cut);
    fixture.release_execute();
    fixture.outcome(&entry).await;
    fixture.registry.finalize().await;
}

pub(crate) fn submission_registry(
    factory: Arc<dyn QuerySessionFactory>,
) -> Arc<TrinoQueryRegistry> {
    let control = QueryControlService::new(Arc::new(
        novarocks_query::query_control::QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            Default::default(),
        ),
    ));
    TrinoQueryRegistry::new(
        tokio::runtime::Handle::current(),
        factory,
        control,
        Duration::from_secs(60),
        crate::QueryInfoPage::Details,
    )
}

#[tokio::test]
async fn invalid_estimates_are_redacted_before_registration() {
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = submission_registry(Arc::new(RefuseWorkFactory(Arc::clone(&opened))));
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let router = access
        .finish(routes(registry.clone(), QueryTextLimit::default(), access))
        .layer(Extension(auth()));

    for (assignment, category) in [
        ("PRIVATE_NAME=42s", "resource name"),
        ("CPU_TIME=secret=value", "assignment"),
        ("CPU_TIME=%zz,CPU_TIME=2s", "URL encoding"),
        ("CPU_TIME=secret,cpu_time=2s", "duration"),
        ("EXECUTION_TIME=1e20s", "duration"),
        ("PEAK_MEMORY=9EB", "data size"),
        ("PEAK_MEMORY=wrongunit", "data size"),
        ("CPU_TIME=1s,cpu_time=2s", "conflicting values"),
        ("cpu_time=2s,CPU_TIME=1s", "conflicting values"),
    ] {
        let request = Request::post(STATEMENT)
            .header(HOST, "localhost")
            .header("x-trino-user", "alice")
            .header("x-trino-resource-estimate", assignment)
            .body(Body::from("SELECT 1"))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let message = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(
            message,
            format!("Invalid X-Trino-Resource-Estimate {category}")
        );
    }
    let control = registry.control();
    let (queries, _) = control
        .visible_client_queries(
            &crate::fixtures::access("alice"),
            None,
            None,
            1,
            Default::default(),
            ClientQueryTime::now(),
        )
        .await
        .unwrap();
    assert!(queries.is_empty());
    assert_eq!(control.client_query_history_status().unwrap().rows, 0);
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    registry.finalize().await;
}

#[tokio::test]
async fn first_get_uses_the_original_mapped_user_groups_headers_and_prepared_definition() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use novarocks_access_control::{AccessError, SystemAction};
    use novarocks_access_control_testkit::{Call, TestPolicy};
    use novarocks_http_access::{Authenticator, IdentityUse};
    use novarocks_http_security::{PreparedAuthentication, config::*};
    let dir = tempfile::tempdir().unwrap();
    let groups = dir.path().join("groups");
    std::fs::write(&groups, "analysts:alice.smith\n").unwrap();
    let policy = Arc::new(TestPolicy::default());
    let role = PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![novarocks_http_access::Method::Insecure],
        allow_insecure_http: true,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Pattern("(.+)@corp".into()),
        password_mapping: Mapping::Identity,
        oauth2: None,
        jwt: None,
        passwords: vec![],
        groups: Some(
            GroupFile {
                path: groups.clone(),
                refresh: Duration::from_millis(1),
                case: GroupCase::Keep,
            }
            .into(),
        ),
    })
    .unwrap()
    .with_access_control(policy.clone())
    .start(1)
    .unwrap();
    let observer = Arc::new(ObserveSubmissionFactory::default());
    let registry = submission_registry(observer.clone());
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject);
    let auth: Arc<dyn Authenticator> = role.clone();
    let router = access
        .finish(routes(registry.clone(), QueryTextLimit::default(), access))
        .layer(Extension(auth));
    let submit = |principal: &str| {
        Request::post(STATEMENT)
            .header(HOST, "localhost")
            .header(
                "authorization",
                format!("Basic {}", STANDARD.encode(principal)),
            )
            .header("x-trino-source", "jdbc#bi.v2")
            .header("x-trino-client-tags", "hipri, finance, hipri")
            .header("x-trino-resource-estimate", "EXECUTION_TIME=2s")
            .header("x-trino-resource-estimate", "PEAK_MEMORY=1GB")
            .header("x-trino-session", "query_priority=3")
            .header(
                crate::prepared::HEADER,
                "p=WITH+SESSION+query_priority+%3D+7+SELECT+1",
            )
    };
    let post = submit("alice.smith@corp")
        .body(Body::from("EXECUTE p"))
        .unwrap();
    let original_headers = post.headers().clone();
    let initial = json(router.clone().oneshot(post).await.unwrap()).await;
    assert!(observer.0.lock().unwrap().is_none());
    std::fs::write(&groups, "operators:alice.smith\nproxies:delegate\n").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = role
                .authenticate(
                    &original_headers,
                    &novarocks_http_access::PublicOrigin {
                        secure: false,
                        base: "http://example.org".into(),
                    },
                    IdentityUse::Statement,
                )
                .await
                .unwrap();
            if current.groups == ["operators"] {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let claim = async |page: &serde_json::Value| {
        let (id, slug, token) = endpoint(page);
        let get = Request::get(format!("/v1/statement/executing/{id}/{slug}/{token}"))
            .header(HOST, "localhost")
            .header("x-trino-source", "other")
            .header("x-trino-client-tags", "different")
            .header("x-trino-resource-estimate", "CPU_TIME=99s")
            .header(crate::prepared::HEADER, "p=SELECT+42")
            .body(Body::empty())
            .unwrap();
        let terminal = json(router.clone().oneshot(get).await.unwrap()).await;
        assert!(terminal.get("error").is_some());
        observer.take()
    };
    let first = claim(&initial).await;
    assert_eq!(first.identity.principal.as_ref(), "alice.smith@corp");
    assert!(!first.identity.credentials_verified());
    assert_eq!(
        first.inputs.authenticated_user.as_deref(),
        Some("alice.smith")
    );
    assert_eq!(first.identity.original_user.as_ref(), "alice.smith");
    assert_eq!(first.identity.original_groups.as_ref(), ["analysts"]);
    assert_eq!(first.identity.user().as_ref(), "alice.smith");
    assert_eq!(first.identity.groups(), ["analysts"]);
    assert_eq!(first.inputs.source.as_deref(), Some("jdbc#bi.v2"));
    assert_eq!(
        first.inputs.client_tags.into_iter().collect::<Vec<_>>(),
        ["hipri", "finance"]
    );
    assert_eq!(first.inputs.estimates.execution_millis, Some(2_000));
    assert_eq!(first.inputs.estimates.peak_bytes, Some(1_073_741_824));
    assert_eq!(first.inputs.estimates.cpu_millis, None);
    assert_eq!(
        first.prepared.unwrap().sql().as_ref(),
        "WITH SESSION query_priority = 7 SELECT 1"
    );

    let proxy = || {
        submit("proxy@corp")
            .header("x-trino-original-user", "delegate")
            .header("x-trino-user", "alice.smith")
            .body(Body::from("EXECUTE p"))
            .unwrap()
    };
    let later = json(router.clone().oneshot(proxy()).await.unwrap()).await;
    let allowed = claim(&later).await;
    assert_eq!(allowed.inputs.authenticated_user.as_deref(), Some("proxy"));
    assert_eq!(allowed.identity.original_user.as_ref(), "delegate");
    assert_eq!(allowed.identity.original_groups.as_ref(), ["proxies"]);
    assert_eq!(allowed.identity.user().as_ref(), "alice.smith");
    assert_eq!(allowed.identity.groups(), ["operators"]);

    policy.decide(|_, call| match call {
        Call::System(SystemAction::Impersonate(_)) => {
            Err(AccessError::Denied("impersonation".into()))
        }
        _ => Ok(()),
    });
    let denied = json(router.clone().oneshot(proxy()).await.unwrap()).await;
    assert!(denied.get("error").is_some());
    assert!(denied.get("nextUri").is_none());
    assert!(observer.0.lock().unwrap().is_none());
    assert_eq!(
        registry
            .control()
            .client_query_history_status()
            .unwrap()
            .rows,
        2
    );
    registry.finalize().await;
    role.shutdown().await;
}
