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

//! Observes body polling and the original query registry across local and primary HTTP dispatch.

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
    TrinoQueryRegistry::new(factory, control, "root".into(), timeout)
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
    let access = HttpAccess::local_client(ForwardedPolicy::Reject);
    let router = access.finish(routes(Arc::clone(&state.registry), state.limit, access));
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
async fn primary_refuses_live_cursor_without_consuming_touching_or_cancelling_it() {
    let opened = Arc::new(AtomicUsize::new(0));
    let registry = registry(Arc::clone(&opened));
    let local_access = HttpAccess::local_client(ForwardedPolicy::Reject);
    let local = local_access.finish(routes(
        Arc::clone(&registry),
        QueryTextLimit::default(),
        local_access,
    ));
    let primary_access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject, true);
    let primary = primary_access.finish(primary_statement_refusals(primary_access));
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
    let entry = registry.lookup(&id, &slug).unwrap();
    let last_activity = *entry.touched.lock().unwrap();

    for method in [Method::GET, Method::HEAD, Method::DELETE] {
        let request = Request::builder()
            .method(method)
            .uri(&cursor)
            .header(HOST, "localhost:18080")
            .header("x-trino-user", "root")
            .body(Body::empty())
            .unwrap();
        let response = primary.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(*entry.touched.lock().unwrap(), last_activity);
        assert!(entry.request.lock().unwrap().is_some());
        assert_eq!(entry.state.lock().await.next_token, 0);
        assert_eq!(opened.load(Ordering::SeqCst), 0);
    }
    let request = Request::get(cursor)
        .header(HOST, "localhost:18080")
        .body(Body::empty())
        .unwrap();
    let result = json(local.oneshot(request).await.unwrap()).await;
    assert_eq!(result["id"], id);
    assert!(result.get("error").is_some()); // The test factory refuses Work after claiming it.
    assert_eq!(opened.load(Ordering::SeqCst), 1);
    registry.finalize().await;
}

#[tokio::test]
async fn submission_access_is_decided_without_polling_a_denied_body() {
    let registry = registry(Arc::new(AtomicUsize::new(0)));
    let local_access = HttpAccess::local_client(ForwardedPolicy::Reject);
    let local = local_access.finish(routes(
        Arc::clone(&registry),
        QueryTextLimit::default(),
        local_access,
    ));
    let primary_access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject, true);
    let primary = primary_access.finish(primary_statement_refusals(primary_access));

    for (router, authority, user, expected) in [
        (local.clone(), "bad.example", "root", StatusCode::FORBIDDEN),
        (
            local.clone(),
            "localhost",
            "other",
            StatusCode::UNAUTHORIZED,
        ),
        (primary, "localhost", "root", StatusCode::FORBIDDEN),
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
    let entry = registry.lookup(&id, &slug).unwrap();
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

#[derive(Default)]
struct ObservePreparedFactory(
    std::sync::Mutex<Option<novarocks_query::session_value::PreparedStatementDefinition>>,
);

impl QuerySessionFactory for ObservePreparedFactory {
    fn open_statement_session(
        &self,
        request: StatementSessionRequest,
    ) -> Result<Arc<dyn QuerySession>, StatementSessionError> {
        let (_, _, session) = request.into_parts();
        *self.0.lock().unwrap() = session.prepared_statements().get("p").cloned();
        Err(StatementSessionError::Service(QueryServiceError::new(
            QueryServiceErrorKind::InvalidValue,
            "Test session construction stops after borrowing its exact definition",
        )))
    }

    fn cancel_all(&self, _: QueryCancellationReason) {}
}

#[tokio::test]
async fn prepared_first_get_preserves_the_original_sql_until_its_last_alias_drops() {
    let observer = Arc::new(ObservePreparedFactory::default());
    let registry = prepared_registry(observer.clone(), Duration::from_secs(60));
    let state = StatementState {
        registry: Arc::clone(&registry),
        limit: QueryTextLimit::default(),
    };
    let queued = json(submit_prepared(&state, "p=SELECT+1,other=SELECT+2").await).await;
    let (id, slug, token) = endpoint(&queued);
    let entry = registry.lookup(&id, &slug).unwrap();
    let sql = queued_sql(&entry, "p");
    let other_sql = queued_sql(&entry, "other");
    assert!(observer.0.lock().unwrap().is_none());
    let failed = json(next(State(Arc::clone(&registry)), Path((id, slug, token))).await).await;
    assert!(failed.get("error").is_some());
    registry.finalize().await;
    assert!(entry.request.lock().unwrap().is_none());
    assert!(other_sql.upgrade().is_none());
    let selected = observer.0.lock().unwrap().take().unwrap();
    assert!(Arc::ptr_eq(&sql.upgrade().unwrap(), selected.sql()));
    assert_eq!(selected.sql().as_ref(), "SELECT 1");
    drop(selected);
    assert!(sql.upgrade().is_none());
}

#[tokio::test]
async fn prepared_post_expiry_releases_queued_sql_with_an_old_lookup() {
    let opened = Arc::new(AtomicUsize::new(0));
    let timeout = Duration::from_secs(60);
    let registry = prepared_registry(Arc::new(RefuseWorkFactory(Arc::clone(&opened))), timeout);
    let state = StatementState {
        registry: Arc::clone(&registry),
        limit: QueryTextLimit::default(),
    };
    let queued = json(submit_prepared(&state, "p=SELECT+1").await).await;
    let (id, slug, _) = endpoint(&queued);
    let entry = registry.lookup(&id, &slug).unwrap();
    let sql = queued_sql(&entry, "p");
    *entry.touched.lock().unwrap() = std::time::Instant::now() - 2 * timeout;
    entry.requests.notify_one();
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
        Some(StatusCode::NOT_FOUND)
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
async fn original_info_uri_is_local_and_uses_authenticated_owner_lookup() {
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
        Arc::new(RefuseWorkFactory(Arc::clone(&opened))),
        control.clone(),
        "root".into(),
        Duration::from_secs(60),
    );
    let local_access = HttpAccess::local_client(ForwardedPolicy::Reject);
    let local = local_access.finish(routes(registry, QueryTextLimit::default(), local_access));
    let primary_access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject, true);
    let primary = primary_access.finish(primary_statement_refusals(primary_access));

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

    let response = primary.oneshot(request(uri, Some("root"))).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    for principal in [None, Some("wrong")] {
        let response = local
            .clone()
            .oneshot(request(uri, principal))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    let forbidden = control.mint_client_query_id();
    let hidden_uri = format!("/v1/query/{}", forbidden.as_str());
    control
        .register_client_query(
            forbidden,
            "another".into(),
            None,
            None,
            ClientQueryTime::now(),
        )
        .unwrap();
    let response = local
        .clone()
        .oneshot(request(&hidden_uri, Some("root")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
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
    let access = HttpAccess::local_client(ForwardedPolicy::Reject);
    let local = access.finish(routes(registry, QueryTextLimit::default(), access));
    let id = control.mint_client_query_id();
    let uri = format!("/v1/query/{}", id.as_str());
    let registration = control
        .register_client_query(id, "root".into(), None, None, ClientQueryTime::now())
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
        Arc::new(RefuseWorkFactory(Arc::clone(&opened))),
        control.clone(),
        "root".into(),
        Duration::from_secs(60),
    );
    let access = HttpAccess::local_client(ForwardedPolicy::Reject);
    let local = access.finish(routes(
        Arc::clone(&registry),
        QueryTextLimit::default(),
        access,
    ));
    let access = HttpAccess::primary(HttpRole::Coordinator, ForwardedPolicy::Reject, true);
    let primary = access.finish(primary_statement_refusals(access));
    let other = control
        .register_client_query(
            control.mint_client_query_id(),
            "other".into(),
            None,
            None,
            ClientQueryTime::now(),
        )
        .unwrap();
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
        for (router, target, host, user, expected) in [
            (&primary, id, "localhost", "root", StatusCode::FORBIDDEN),
            (&local, id, "bad.example", "root", StatusCode::FORBIDDEN),
            (&local, id, "wrong-host", "wrong", StatusCode::FORBIDDEN),
            (&local, id, "localhost", "wrong", StatusCode::UNAUTHORIZED),
            (
                &local,
                "Bad_ID",
                "localhost",
                "root",
                StatusCode::BAD_REQUEST,
            ),
            (
                &local,
                other.id().as_str(),
                "localhost",
                "root",
                StatusCode::FORBIDDEN,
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
            (&local, id, "localhost", "root", accepted),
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
        assert!(message.contains("root"), "{message}");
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
    assert!(control.withdraw_client_query(&other));
    assert_eq!(opened.load(Ordering::SeqCst), 0);
    registry.finalize().await;
}
