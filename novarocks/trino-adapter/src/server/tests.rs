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

//! Observes the original serving admission and Host guard through a loopback listener.

use super::*;
use novarocks_http_access::{ForwardedPolicy, NodeInfo, NodeInfoLifecycle};
use novarocks_query_application::serving_admission::{
    FrontendServingAdmission, FrontendServingState,
};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
struct InfoOnlyFactory;
impl novarocks_query_application::session::QuerySessionFactory for InfoOnlyFactory {
    fn open_statement_session(
        &self,
        _: novarocks_query_application::session::StatementSessionRequest,
    ) -> Result<
        Arc<dyn novarocks_query_application::session::QuerySession>,
        novarocks_query_application::session_value::StatementSessionError,
    > {
        unreachable!("info-only test")
    }
    fn cancel_all(&self, _: novarocks_query_application::cancellation::QueryCancellationReason) {}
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
async fn info_uses_real_lifecycle_and_host_guard_precedes_routes() {
    let admission = FrontendServingAdmission::new();
    let access = HttpAccess::local_client(ForwardedPolicy::Reject);
    let started_at = Instant::now() - Duration::from_secs(5);
    let info = NodeInfo::new(
        "fe-blue".into(),
        "test-version".into(),
        "blue_".into(),
        true,
        started_at,
    );
    let lifecycle = admission.clone();
    let routes = info.routes(access, move || {
        let phase = lifecycle.phase();
        NodeInfoLifecycle {
            started: phase.ever_ready,
            shutting_down: matches!(
                phase.state,
                FrontendServingState::Draining | FrontendServingState::Stopping
            ),
        }
    });
    let mut listener = TrinoListener::bind_with_access(
        &TrinoListenerSettings {
            port: 0,
            ..Default::default()
        },
        Arc::new(InfoOnlyFactory),
        novarocks_query_application::session_control::QueryControlService::new(Arc::new(
            novarocks_query_application::query_control::QueryApplicationControl::new(
                novarocks_types::FrontendProcessId::new_v7(),
            ),
        )),
        access,
        routes,
    )
    .await
    .unwrap();
    assert!(listener.bound_addr().ip().is_loopback());
    let starting = request(listener.bound_addr(), "/v1/info", Some("localhost")).await;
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
    let ready = request(listener.bound_addr(), "/v1/info", Some("127.0.0.1:8080")).await;
    assert!(ready.contains("\"starting\":false"));
    for host in [None, Some("evil.example")] {
        let response = request(listener.bound_addr(), "/v1/info", host).await;
        assert!(response.starts_with("HTTP/1.0 403"), "{response}");
    }
    listener.begin_drain();
    listener.finalize();
    listener.wait_stopped().await.unwrap();
}
