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
use crate::rest_protocol::test_server::{BodyPlan, Reply, Script, TestServer};

#[tokio::test]
async fn a_redirect_is_reported_and_never_followed() {
    let target = TestServer::start(Script::new().on("GET", "/moved", Reply::status(200)));
    let origin = TestServer::start(
        Script::new()
            .on(
                "GET",
                "/v1/config",
                Reply::redirect(307, &format!("{}/moved", target.url())),
            )
            .on("GET", "/local", Reply::status(200)),
    );
    let (stage, body) = test_client(Duration::from_secs(2))
        .send_once(
            get(format!("{}/v1/config", origin.url())),
            &[200],
            &RequestContext::default(),
        )
        .await
        .expect("the original transport fixture has no MIO refusal");
    assert!(
        matches!(stage, RestSendStage::Status { code: 307, ref header_names }
        if header_names.iter().any(|name| name == "location"))
    );
    assert!(body.is_none());
    assert!(target.requests().is_empty());
    assert_eq!(origin.requests().len(), 1);
}

#[tokio::test]
async fn a_close_after_reading_the_request_is_written_without_status() {
    let server = TestServer::start(Script::new().on("POST", "/commit", Reply::CloseAfterRequest));
    let request = RestRequest::new(
        Method::POST,
        format!("{}/commit", server.url()),
        HeaderMap::new(),
    )
    .with_json_body(&serde_json::json!({"k": 1}));
    let (stage, body) = test_client(Duration::from_secs(2))
        .send_once(request, &[200], &RequestContext::default())
        .await
        .expect("the original transport fixture has no MIO refusal");
    assert!(
        matches!(stage, RestSendStage::WrittenNoStatus(_)),
        "{stage:?}"
    );
    assert!(body.is_none());
    // The request reached the server exactly once.
    assert_eq!(server.count("POST", "/commit"), 1);
    assert_eq!(server.requests()[0].body, br#"{"k":1}"#);
}

#[tokio::test]
async fn a_close_after_the_status_line_is_written_without_status() {
    let server =
        TestServer::start(Script::new().on("GET", "/v1/config", Reply::CloseAfterStatusLine(200)));
    let (stage, _) = test_client(Duration::from_secs(2))
        .send_once(
            get(format!("{}/v1/config", server.url())),
            &[200],
            &RequestContext::default(),
        )
        .await
        .expect("the original transport fixture has no MIO refusal");
    assert!(
        matches!(stage, RestSendStage::WrittenNoStatus(_)),
        "{stage:?}"
    );
}

#[tokio::test]
async fn a_read_timeout_is_written_without_status() {
    let server = TestServer::start(Script::new().on("GET", "/v1/config", Reply::NeverAnswer));
    let (stage, body) = test_client(Duration::from_millis(200))
        .send_once(
            get(format!("{}/v1/config", server.url())),
            &[200],
            &RequestContext::default(),
        )
        .await
        .expect("the original transport fixture has no MIO refusal");
    assert_eq!(
        stage,
        RestSendStage::WrittenNoStatus(NoStatusCause::ReadTimeout)
    );
    assert!(body.is_none());
    assert_eq!(server.count("GET", "/v1/config"), 1);
}

#[tokio::test]
async fn a_non_success_body_is_never_read() {
    // Far more than socket buffers and the client's read-ahead can hold:
    // the server can finish writing only if the client consumes it.
    const TOTAL: usize = 64 * 1024 * 1024;
    let server = TestServer::start(Script::new().on(
        "GET",
        "/table",
        Reply::status(503).with_body(BodyPlan::Streamed {
            total: TOTAL,
            piece: 64 * 1024,
        }),
    ));
    let (stage, body) = test_client(Duration::from_secs(2))
        .send_once(
            get(format!("{}/table", server.url())),
            &[200],
            &RequestContext::default(),
        )
        .await
        .expect("the original transport fixture has no MIO refusal");
    assert!(matches!(stage, RestSendStage::Status { code: 503, .. }));
    assert!(body.is_none());
    let outcomes = server.shut_down();
    assert_eq!(outcomes.len(), 1);
    assert!(!outcomes[0].complete);
    assert!(outcomes[0].written < TOTAL);
}

#[tokio::test]
async fn a_success_body_is_read_in_chunks_with_its_headers_named() {
    let server = TestServer::start(
        Script::new().on(
            "GET",
            "/table",
            Reply::status(200)
                .with_header("x-secret-header", "header-value-canary")
                .with_body(BodyPlan::Chunked(vec![
                    (Duration::ZERO, b"{\"a\":".to_vec()),
                    (Duration::from_millis(30), b"1}".to_vec()),
                ])),
        ),
    );
    let (stage, body) = test_client(Duration::from_secs(2))
        .send_once(
            get(format!("{}/table", server.url())),
            &[200],
            &RequestContext::default(),
        )
        .await
        .expect("the original transport fixture has no MIO refusal");
    let RestSendStage::Status { code, header_names } = &stage else {
        panic!("{stage:?}");
    };
    assert_eq!(*code, 200);
    assert!(header_names.iter().any(|name| name == "x-secret-header"));
    assert!(!format!("{stage:?}").contains("header-value-canary"));
    let mut body = body.expect("success body");
    let mut chunks = Vec::new();
    while let Some(chunk) = body.next_chunk().await.unwrap() {
        chunks.push(chunk);
    }
    assert!(chunks.len() >= 2, "{chunks:?}");
    assert_eq!(chunks.concat(), b"{\"a\":1}");
}

#[tokio::test]
async fn production_client_does_not_preempt_a_grant_with_the_old_read_cap() {
    let server = TestServer::start(Script::new().on(
        "GET",
        "/long-evidence",
        Reply::json(200, &serde_json::json!({"complete":true})).with_delay(Duration::from_secs(31)),
    ));
    let context = RequestContext::with_deadline(Instant::now() + Duration::from_secs(45));
    let (stage, body) = RestHttpClient::new()
        .unwrap()
        .send_once(
            get(format!("{}/long-evidence", server.url())),
            &[200],
            &context,
        )
        .await
        .expect("the original transport fixture has no MIO refusal");
    assert!(
        matches!(stage, RestSendStage::Status { code: 200, .. }),
        "{stage:?}"
    );
    assert_eq!(
        body.unwrap().read_to_end().await.unwrap(),
        br#"{"complete":true}"#
    );
    assert_eq!(server.requests_to("GET", "/long-evidence").len(), 1);
}

#[tokio::test]
async fn a_body_read_stops_at_the_caller_deadline() {
    let server = TestServer::start(Script::new().on(
        "GET",
        "/table",
        Reply::status(200).with_body(BodyPlan::Chunked(vec![
            (Duration::ZERO, b"{".to_vec()),
            (Duration::from_secs(5), b"}".to_vec()),
        ])),
    ));
    // Construct the role-local client before the caller's request grant.
    let client = test_client(Duration::from_secs(10));
    let context = RequestContext::with_deadline(Instant::now() + Duration::from_millis(300));
    let (_, body) = client
        .send_once(get(format!("{}/table", server.url())), &[200], &context)
        .await
        .expect("the original transport fixture has no MIO refusal");
    drop(client);
    let started = std::time::Instant::now();
    assert_eq!(
        body.expect("success body").read_to_end().await,
        Err(BodyReadError::DeadlineExceeded)
    );
    assert!(started.elapsed() < Duration::from_secs(3));
}
#[tokio::test]
async fn the_caller_deadline_bounds_waiting_for_response_headers() {
    let server = TestServer::start(Script::new().on(
        "GET",
        "/table",
        Reply::status(200).with_delay(Duration::from_secs(2)),
    ));
    // Construct the role-local client before the caller's request grant.
    let client = test_client(Duration::from_secs(10));
    let context = RequestContext::with_deadline(Instant::now() + Duration::from_millis(100));
    let started = std::time::Instant::now();
    let (stage, body) = client
        .send_once(get(format!("{}/table", server.url())), &[200], &context)
        .await
        .expect("the original transport fixture has no MIO refusal");
    drop(client);
    assert_eq!(
        stage,
        RestSendStage::WrittenNoStatus(NoStatusCause::DeadlineExceeded)
    );
    assert!(body.is_none());
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(server.wait_for(Duration::from_secs(1), |requests| {
        requests
            .iter()
            .any(|request| request.method == "GET" && request.path() == "/table")
    }));
    assert_eq!(server.count("GET", "/table"), 1);
}

#[tokio::test]
async fn response_header_wait_and_slow_body_share_one_deadline() {
    let server = TestServer::start(
        Script::new().on(
            "GET",
            "/table",
            Reply::status(200)
                .with_delay(Duration::from_millis(100))
                .with_body(BodyPlan::Chunked(vec![
                    (Duration::ZERO, b"a".to_vec()),
                    (Duration::from_millis(100), b"b".to_vec()),
                    (Duration::from_millis(100), b"c".to_vec()),
                    (Duration::from_millis(100), b"d".to_vec()),
                ])),
        ),
    );
    // Construct the role-local client before the caller's request grant.
    let client = test_client(Duration::from_secs(2));
    let context = RequestContext::with_deadline(Instant::now() + Duration::from_millis(250));
    let (stage, body) = client
        .send_once(get(format!("{}/table", server.url())), &[200], &context)
        .await
        .expect("the original transport fixture has no MIO refusal");
    drop(client);
    assert!(matches!(stage, RestSendStage::Status { code: 200, .. }));
    assert_eq!(
        body.unwrap().read_to_end().await,
        Err(BodyReadError::DeadlineExceeded)
    );
    assert_eq!(server.count("GET", "/table"), 1);
}
