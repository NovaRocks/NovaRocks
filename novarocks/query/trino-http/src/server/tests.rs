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

//! Observes the original serving admission and the shared FE service.

use super::*;
use novarocks_http_access::{ForwardedPolicy, NodeInfo, NodeInfoLifecycle};
use novarocks_query::serving_admission::{CoordinatorServingAdmission, CoordinatorServingState};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
struct InfoOnlyFactory;
impl novarocks_query::session::QuerySessionFactory for InfoOnlyFactory {
    fn check_client_registration(
        &self,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        Ok(())
    }

    fn open_statement_session(
        &self,
        _: novarocks_query::session::StatementSessionRequest,
    ) -> Result<
        Arc<dyn novarocks_query::session::QuerySession>,
        novarocks_query::session_value::StatementSessionError,
    > {
        unreachable!("info-only test")
    }
    fn cancel_all(&self, _: novarocks_query::cancellation::QueryCancellationReason) {}
}
async fn request(address: SocketAddr, path: &str, host: Option<&str>) -> String {
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let host = host.map_or(String::new(), |host| format!("Host: {host}\r\n"));
    let request = format!("GET {path} HTTP/1.0\r\n{host}Connection: close\r\n\r\n");
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await.unwrap();
    String::from_utf8(response).unwrap()
}
#[tokio::test]
async fn info_uses_real_lifecycle_and_shutdown_belongs_to_the_service() {
    let admission = CoordinatorServingAdmission::new();
    let access = HttpAccess::primary(
        novarocks_http_access::HttpRole::Coordinator,
        ForwardedPolicy::Reject,
    );
    let started_at = Instant::now() - Duration::from_secs(5);
    let info = NodeInfo::new(
        "fe-blue".into(),
        "test-version".into(),
        "blue_".into(),
        true,
        "process".into(),
        started_at,
    );
    let lifecycle = admission.clone();
    let observe = move || {
        let phase = lifecycle.phase();
        NodeInfoLifecycle {
            started: phase.ever_ready,
            shutting_down: matches!(
                phase.state,
                CoordinatorServingState::Draining | CoordinatorServingState::Stopping
            ),
        }
    };
    let routes = info.routes(access, observe, None);
    let mut listener = TrinoService::start(
        tokio::runtime::Handle::current(),
        &TrinoServiceSettings::default(),
        Arc::new(InfoOnlyFactory),
        novarocks_query::session_control::QueryControlService::new(Arc::new(
            novarocks_query::query_control::QueryApplicationControl::new(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            ),
        )),
        access,
    );
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    let router = access.finish(routes.merge(listener.router()));
    let serving = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
    let starting = request(address, "/v1/info", Some("localhost")).await;
    assert!(starting.starts_with("HTTP/1.0 200"));
    let body: serde_json::Value =
        serde_json::from_str(starting.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(body["starting"], true);
    assert_eq!(body["nodeVersion"]["version"], "test-version");
    assert_eq!(body["environment"], "blue_");
    assert_eq!(body["nodeId"], "fe-blue");
    assert_eq!(body["coordinator"], true);
    assert_eq!(body["state"], "ACTIVE");
    assert_eq!(body.as_object().unwrap().len(), 7);
    let uptime = body["uptime"]
        .as_str()
        .unwrap()
        .trim_end_matches("ms")
        .parse::<u64>()
        .unwrap();
    assert!(uptime >= 5_000);
    admission.mark_ready().unwrap();
    let ready = request(address, "/v1/info", Some("127.0.0.1:8080")).await;
    assert!(ready.contains("\"starting\":false"));
    let remote = request(address, "/v1/info", Some("sql.example")).await;
    assert!(remote.starts_with("HTTP/1.0 200"));
    serving.abort();
    let _ = serving.await;
    assert!(listener.poll_failure().is_none());
    listener.begin_drain();
    listener.finalize();
    listener.wait_stopped().await.unwrap();
}

// Each mount is polled on a disposable current-thread runtime, as the
// production listeners are. Only the service runtime survives all requests.
fn listener_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn service_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

fn mount(service: &TrinoService, access: HttpAccess, tls: bool) -> Router {
    access
        .finish(service.router())
        .layer(axum::Extension(crate::routes::tests::auth()))
        .layer(axum::Extension(novarocks_http_access::ConnectionFacts {
            peer: "127.0.0.1:41280".parse().unwrap(),
            tls,
        }))
}

async fn issue(router: Router, next: Option<&str>) -> serde_json::Value {
    use axum::{
        body::Body,
        http::{Request, StatusCode, Uri},
    };
    use tower::ServiceExt;
    let request = match next {
        None => Request::post("/v1/statement")
            .header("host", "client.example:8080")
            .header("x-trino-user", "root")
            .header("x-trino-catalog", "input_lake")
            .header("x-trino-schema", "input_schema")
            .body(Body::from("SELECT fixture"))
            .unwrap(),
        Some(uri) => Request::get(uri.parse::<Uri>().unwrap().path())
            .header("host", "second.example:8443")
            .body(Body::empty())
            .unwrap(),
    };
    let response = router.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .extensions()
            .get::<novarocks_http_security::transport::ResponsePolicy>()
            .is_some()
    );
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[test]
fn query_driver_and_last_page_survive_listener_runtime_shutdowns() {
    let fe = service_runtime();
    let access = HttpAccess::primary(
        novarocks_http_access::HttpRole::Coordinator,
        ForwardedPolicy::Reject,
    );
    let (fixture, factory, control) =
        fe.block_on(async { crate::fixtures::Fixture::service_inputs() });
    let mut service = TrinoService::start(
        fe.handle().clone(),
        &TrinoServiceSettings::default(),
        factory,
        control,
        access,
    );
    let queued = listener_runtime().block_on(issue(mount(&service, access, false), None));
    let first = queued["nextUri"].as_str().unwrap();
    assert!(first.starts_with("http://client.example:8080/"));

    // Lose the first GET after it claims the original session but before
    // output. Dropping its runtime must not drop the FE driver's work.
    {
        let listener = listener_runtime();
        let router = mount(&service, access, true);
        listener.block_on(async {
            tokio::select! {
                biased;
                _ = fixture.started() => {}
                result = issue(router, Some(first)) => panic!("unexpected result before session start: {result}"),
            }
        });
    }
    fixture.release_execute();
    let data = listener_runtime().block_on(issue(mount(&service, access, true), Some(first)));
    assert_eq!(data["id"], queued["id"]);
    assert_eq!(data["infoUri"], queued["infoUri"]);
    assert_eq!(data["data"], serde_json::json!([["row-one"], ["row-two"]]));
    let last = data["nextUri"].as_str().unwrap();
    assert!(last.starts_with("http://client.example:8080/"));
    assert_ne!(first.rsplit('/').nth(1), last.rsplit('/').nth(1));
    assert!(service.poll_failure().is_none());

    // Keep the data available after its listener has stopped. A different
    // mount can both replay that page and acknowledge it exactly once.
    let remaining = listener_runtime();
    let router = mount(&service, access, false);
    assert_eq!(remaining.block_on(issue(router.clone(), Some(first))), data);
    let terminal = remaining.block_on(issue(router.clone(), Some(last)));
    assert_eq!(terminal["stats"]["state"], "FINISHED");
    assert_eq!(terminal["infoUri"], queued["infoUri"]);
    assert_eq!(remaining.block_on(issue(router, Some(last))), terminal);
    service.finalize();
    service.finalize();
    fe.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), service.wait_stopped())
            .await
            .unwrap()
            .unwrap();
        service.wait_stopped().await.unwrap();
        fixture.assert_released().await;
    });
}

#[test]
fn client_timer_and_history_expiry_run_without_a_listener() {
    use novarocks_query::{
        query_control::{ClientQueryHistoryConfig, QueryApplicationControl},
        session_control::QueryControlService,
    };
    let fe = service_runtime();
    let access = HttpAccess::primary(
        novarocks_http_access::HttpRole::Coordinator,
        ForwardedPolicy::Reject,
    );
    let control = QueryControlService::new(Arc::new(
        QueryApplicationControl::with_client_query_history(
            novarocks_cluster_types::testkit::coordinator_process_id(),
            ClientQueryHistoryConfig {
                max_history: 0,
                min_expire_age: Duration::from_millis(250),
                ..Default::default()
            },
        ),
    ));
    let settings = TrinoServiceSettings {
        client_timeout: Duration::from_millis(100),
        ..TrinoServiceSettings::default()
    };
    let mut service = TrinoService::start(
        fe.handle().clone(),
        &settings,
        Arc::new(InfoOnlyFactory),
        control.clone(),
        access,
    );
    let mut history = control.subscribe_client_query_history().unwrap();
    let queued = listener_runtime().block_on(issue(mount(&service, access, true), None));
    let mut uri = queued["nextUri"].as_str().unwrap().rsplit('/');
    let token = uri.next().unwrap().parse().unwrap();
    let slug = uri.next().unwrap();
    let id = uri.next().unwrap();
    assert_eq!(control.client_query_history_status().unwrap().rows, 0);
    fe.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), async {
            history.wait_for(Option::is_some).await.unwrap();
            assert_eq!(control.client_query_history_status().unwrap().rows, 1);
            history.wait_for(Option::is_none).await.unwrap();
            assert_eq!(control.client_query_history_status().unwrap().rows, 0);
        })
        .await
        .unwrap();
        assert!(service.registry.lookup(id, slug, token).is_none());
        assert!(service.poll_failure().is_none());
        service.finalize();
        service.wait_stopped().await.unwrap();
    });
}
