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
use crate::loopback_s3::{LoopbackS3Config, LoopbackS3Fixture, LoopbackS3Object};
use std::time::Instant;

const SIGNED: &str = "AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=must-not-log";

fn fixture_with_object(bytes: &[u8]) -> (LoopbackS3Fixture, DelayedS3Proxy) {
    let upstream = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key("test-key"))
        .expect("start upstream S3 fixture");
    upstream
        .replace_object_for_test(LoopbackS3Object {
            bucket: "bucket".to_string(),
            key: "data/file.parquet".to_string(),
            bytes: bytes.to_vec(),
        })
        .expect("install object");
    let proxy = DelayedS3Proxy::start(DelayedS3Config {
        downstream: upstream.endpoint().to_string(),
        delay: Duration::ZERO,
    })
    .expect("start delayed proxy");
    (upstream, proxy)
}

const OBJECT: &str = "/bucket/data/file.parquet";

fn get_object(url: &str, range: Option<&str>) -> (StatusCode, Bytes) {
    let mut request = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
        .get(url)
        .header(header::AUTHORIZATION, SIGNED);
    if let Some(range) = range {
        request = request.header(header::RANGE, range);
    }
    let response = request.send().unwrap();
    (response.status(), response.bytes().unwrap())
}

// Inspect the subscriptions themselves to distinguish waiting on the
// object decision from arriving at the proxy or opening a connection.
fn await_requests(gate: &DelayedS3ObjectGate, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while gate.access.receiver_count() != count {
        assert!(
            Instant::now() < deadline,
            "object gate has {} requests",
            gate.in_flight()
        );
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn object_gate_blocks_parallel_body_gets_including_ranges_but_allows_head() {
    let (upstream, proxy) = fixture_with_object(b"abcdef");
    let gate = proxy.gate_object_gets(OBJECT, "exact").unwrap();
    let url = format!("{}{OBJECT}", proxy.endpoint());
    thread::scope(|scope| {
        let full = scope.spawn(|| get_object(&url, None));
        let range = scope.spawn(|| get_object(&url, Some("bytes=2-4")));
        await_requests(&gate, 2);
        assert_eq!(upstream.request_count(), 0);
        let head = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .head(&url)
            .header(header::AUTHORIZATION, SIGNED)
            .send()
            .unwrap();
        assert_eq!(head.status(), StatusCode::OK);
        assert_eq!(upstream.request_count(), 1);
        gate.release();
        assert_eq!(
            full.join().unwrap(),
            (StatusCode::OK, Bytes::from_static(b"abcdef"))
        );
        assert_eq!(
            range.join().unwrap(),
            (StatusCode::PARTIAL_CONTENT, Bytes::from_static(b"cde"))
        );
    });
    await_requests(&gate, 0);
    assert_eq!(upstream.request_count(), 3);
}

#[test]
fn object_gate_failure_covers_waiters_and_subsequent_retries_until_drop() {
    let (upstream, proxy) = fixture_with_object(b"abc");
    let gate = proxy.gate_object_gets(OBJECT, "exact").unwrap();
    let url = format!("{}{OBJECT}", proxy.endpoint());
    thread::scope(|scope| {
        let read = scope.spawn(|| get_object(&url, None));
        await_requests(&gate, 1);
        gate.fail();
        assert_eq!(read.join().unwrap().0, StatusCode::NOT_FOUND);
    });
    gate.release();
    assert_eq!(get_object(&url, Some("bytes=0-1")).0, StatusCode::NOT_FOUND);
    assert_eq!(upstream.request_count(), 0);
    drop(gate);
    assert_eq!(get_object(&url, None).0, StatusCode::OK);
}

#[test]
fn object_gate_can_decide_before_first_get_and_wakes_on_owner_exit() {
    for fail in [false, true] {
        let (_upstream, proxy) = fixture_with_object(b"abc");
        let gate = proxy.gate_object_gets(OBJECT, "exact").unwrap();
        let url = format!("{}{OBJECT}", proxy.endpoint());
        if fail {
            gate.fail();
            assert_eq!(get_object(&url, None).0, StatusCode::NOT_FOUND);
        } else {
            gate.release();
            assert_eq!(get_object(&url, None).0, StatusCode::OK);
        }
        drop(gate);
        let gate = proxy.gate_object_gets(OBJECT, "exact").unwrap();
        let reader = thread::spawn(move || get_object(&url, None));
        await_requests(&gate, 1);
        if fail {
            drop(gate);
        } else {
            drop(proxy);
        }
        assert_eq!(reader.join().unwrap().0, StatusCode::OK);
    }
}

#[test]
fn cancelled_hold_requires_its_own_request_or_connection_exit() {
    use std::io::Write;
    use std::net::{Shutdown, TcpStream};

    let (_upstream, proxy) = fixture_with_object(b"held bytes");
    let hold = proxy
        .hold_next_read_with_suffix(".parquet")
        .expect("arm real hold");
    let address = proxy
        .endpoint()
        .strip_prefix("http://")
        .expect("loopback HTTP endpoint");
    let mut held_client = TcpStream::connect(address).expect("connect held client");
    write!(held_client, "GET /bucket/data/file.parquet HTTP/1.1\r\nHost: {address}\r\nAuthorization: {SIGNED}\r\n\r\n")
        .expect("send held request");
    hold.wait_until_entered(Duration::from_secs(5))
        .expect("held request entered");
    let held = hold
        .read_exit_observation()
        .expect("bound request identity");
    assert!(!held.upstream_body_complete && !held.exact_connection_closed);

    let unrelated = TcpStream::connect(address).expect("connect another client");
    unrelated
        .shutdown(Shutdown::Both)
        .expect("close unrelated client");
    drop(unrelated);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !proxy.connection_log().iter().any(|event| {
        event.kind == DelayedS3ConnectionEventKind::Closed
            && event.connection_id != held.connection_id
    }) {
        assert!(
            Instant::now() < deadline,
            "unrelated connection did not close"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let unrelated_exit = hold
        .read_exit_observation()
        .expect("read exact terminal facts");
    assert!(!unrelated_exit.upstream_body_complete && !unrelated_exit.exact_connection_closed);
    assert!(
        hold.wait_until_cancelled_read_exited(Duration::from_millis(20))
            .is_err()
    );

    held_client
        .shutdown(Shutdown::Both)
        .expect("cancel exact held connection");
    drop(held_client);
    let exact_exit = hold
        .wait_until_cancelled_read_exited(Duration::from_secs(5))
        .expect("exact cancelled route physically exited");
    assert_eq!(exact_exit.request_id, held.request_id);
    assert_eq!(exact_exit.connection_id, held.connection_id);
    assert!(exact_exit.exact_connection_closed && !exact_exit.upstream_body_complete);
    hold.release();
    // A cancelled route is not proof that the upstream body was read.
    assert!(
        hold.wait_until_forwarded(Duration::from_millis(20))
            .is_err()
    );
}

#[test]
fn repeated_event_drains_preserve_a_full_pilot_window_without_growth() {
    let (_upstream, proxy) = fixture_with_object(b"x");
    let event = DelayedS3Event {
        kind: DelayedS3EventKind::Arrived,
        status: None,
        request_id: 0,
        connection_id: 1,
        elapsed_millis: 0,
        protocol: "http/1.1".to_string(),
        method: Method::GET,
        object_id: Some("data-1".to_string()),
        read_class: Some(DelayedS3ReadClass::Data),
        range: Some("bytes=0-1".to_string()),
        bytes: 0,
    };
    let mut drained = 0;
    // One 120 s window can have at least 240 files per each of 1,000
    // queries, with several event phases for every request.
    for index in 0..(240_000 * 3) {
        let mut event = event.clone();
        event.request_id = index + 1;
        proxy.state.record(event);
        if index % 4_096 == 4_095 {
            let batch = proxy.take_event_log().expect("complete bounded batch");
            assert_eq!(batch.len(), 4_096);
            drained += batch.len();
        }
    }
    drained += proxy.take_event_log().expect("final batch").len();
    assert_eq!(drained, 720_000);
    assert!(proxy.event_log().is_empty());
    assert_eq!(proxy.snapshot().event_overflow, 0);
}

#[test]
fn raw_event_overflow_is_sticky_and_fails_closed() {
    let (_upstream, proxy) = fixture_with_object(b"x");
    let event = DelayedS3Event {
        kind: DelayedS3EventKind::Arrived,
        status: None,
        request_id: 1,
        connection_id: 1,
        elapsed_millis: 0,
        protocol: "http/1.1".to_string(),
        method: Method::GET,
        object_id: None,
        read_class: None,
        range: None,
        bytes: 0,
    };
    for _ in 0..=MAX_EVENT_ENTRIES {
        proxy.state.record(event.clone());
    }
    assert_eq!(proxy.snapshot().event_overflow, 1);
    assert!(proxy.take_event_log().is_err());
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| proxy.event_log())).is_err());
    assert_eq!(
        proxy.state.events.lock().expect("event log").len(),
        MAX_EVENT_ENTRIES
    );
}

fn exact_range(range: &str) -> DelayedS3ReadMatch {
    DelayedS3ReadMatch {
        method: Method::GET,
        object_path: "/bucket/data/file.parquet".to_string(),
        object_id: "data-1".to_string(),
        range: Some(range.to_string()),
    }
}

#[test]
fn exact_hold_skips_other_method_range_and_object() {
    let (_upstream, proxy) = fixture_with_object(b"abcdefghij");
    proxy
        .label_read_class(&exact_range("bytes=4-6"), DelayedS3ReadClass::Data)
        .expect("label data range");
    let hold = proxy
        .hold_next_read_matching(exact_range("bytes=4-6"), DelayedS3HoldMode::BeforeForward)
        .expect("arm exact hold");
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("client");
    let url = format!("{}/bucket/data/file.parquet", proxy.endpoint());
    assert_eq!(
        client
            .head(&url)
            .header(header::AUTHORIZATION, SIGNED)
            .send()
            .expect("HEAD")
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(&url)
            .header(header::AUTHORIZATION, SIGNED)
            .header(header::RANGE, "bytes=4-5")
            .send()
            .expect("other range")
            .bytes()
            .expect("bytes"),
        "ef"
    );
    assert_eq!(
        client
            .get(format!("{}/bucket/other", proxy.endpoint()))
            .header(header::AUTHORIZATION, SIGNED)
            .header(header::RANGE, "bytes=4-6")
            .send()
            .expect("other object")
            .status(),
        StatusCode::NOT_FOUND
    );
    let worker = thread::spawn(move || {
        client
            .get(url)
            .header(header::AUTHORIZATION, SIGNED)
            .header(header::RANGE, "bytes=4-6")
            .send()
            .expect("held GET")
            .bytes()
            .expect("held bytes")
    });
    hold.wait_until_entered(Duration::from_secs(2))
        .expect("exact request entered");
    assert!(!worker.is_finished());
    hold.release();
    assert_eq!(worker.join().expect("worker"), "efg");
    let events = proxy.event_log();
    let held: Vec<_> = events
        .iter()
        .filter(|event| event.object_id.as_deref() == Some("data-1"))
        .collect();
    assert!(
        held.iter()
            .any(|event| event.kind == DelayedS3EventKind::Arrived
                && event.range.as_deref() == Some("bytes=4-6"))
    );
    assert!(
        held.iter()
            .any(|event| event.kind == DelayedS3EventKind::BodyComplete && event.bytes == 3)
    );
    assert_eq!(proxy.snapshot().event_overflow, 0);
}

#[test]
fn connection_ids_count_new_connections_not_gets() {
    let (_upstream, proxy) = fixture_with_object(b"abcdefghij");
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("client");
    let url = format!("{}/bucket/data/file.parquet", proxy.endpoint());
    for _ in 0..2 {
        assert_eq!(
            client
                .get(&url)
                .header(header::AUTHORIZATION, SIGNED)
                .send()
                .expect("GET")
                .bytes()
                .expect("body"),
            "abcdefghij"
        );
    }
    let events = proxy.event_log();
    let arrivals: Vec<_> = events
        .iter()
        .filter(|event| event.kind == DelayedS3EventKind::Arrived)
        .collect();
    assert_eq!(arrivals.len(), 2);
    assert_eq!(arrivals[0].connection_id, arrivals[1].connection_id);
    assert_eq!(arrivals[0].protocol, "http/1.1");
    assert_eq!(proxy.snapshot().gets, 2);
    assert_eq!(proxy.snapshot().observed_be_connections, 1);
    // The loopback fixture closes each response, so the proxy must open
    // one upstream connection per GET even though its client is reused.
    assert_eq!(proxy.snapshot().upstream_connect_attempts, 2);
    assert_eq!(proxy.snapshot().upstream_connections_established, 2);
    assert_eq!(proxy.snapshot().upstream_http1_responses, 2);
    assert_eq!(proxy.snapshot().upstream_http2_responses, 0);
    let accepted = proxy.connection_log()[0];
    assert_eq!(accepted.kind, DelayedS3ConnectionEventKind::Accepted);
    assert!(accepted.elapsed_millis <= arrivals[0].elapsed_millis);
    assert!(arrivals[0].elapsed_millis <= arrivals[1].elapsed_millis);
    assert!(arrivals[1].elapsed_millis <= proxy.elapsed_millis());
    for request_id in [arrivals[0].request_id, arrivals[1].request_id] {
        let phases: Vec<_> = events
            .iter()
            .filter(|event| event.request_id == request_id)
            .collect();
        assert_eq!(phases[0].kind, DelayedS3EventKind::Arrived);
        assert_eq!(phases[1].kind, DelayedS3EventKind::UpstreamStarted);
        assert_eq!(phases[2].kind, DelayedS3EventKind::UpstreamHeaders);
        assert_eq!(phases[3].kind, DelayedS3EventKind::BodyComplete);
        assert!(
            phases
                .windows(2)
                .all(|pair| { pair[0].elapsed_millis <= pair[1].elapsed_millis })
        );
    }
}

#[test]
fn accepts_and_closes_idle_be_facing_connection_without_get() {
    let (_upstream, proxy) = fixture_with_object(b"x");
    let address = proxy.listener_addr;
    let socket = std::net::TcpStream::connect(address).expect("connect idle BE-facing socket");
    let deadline = Instant::now() + Duration::from_secs(2);
    while proxy.connection_log().is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    let accepted = proxy.connection_log()[0];
    assert_eq!(accepted.kind, DelayedS3ConnectionEventKind::Accepted);
    assert_eq!(accepted.connection_id, 1);
    assert!(accepted.elapsed_millis <= proxy.elapsed_millis());
    assert_eq!(proxy.snapshot().gets, 0);
    drop(socket);
    while proxy.connection_log().len() < 2 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    let closed = proxy.connection_log()[1];
    assert_eq!(closed.kind, DelayedS3ConnectionEventKind::Closed);
    assert_eq!(closed.connection_id, 1);
    assert!(accepted.elapsed_millis <= closed.elapsed_millis);
    assert!(closed.elapsed_millis <= proxy.elapsed_millis());
}

#[test]
fn streaming_prefix_hold_observes_client_close_before_release() {
    use std::io::Read;
    let (_upstream, proxy) = fixture_with_object(b"abcdefghij");
    let hold = proxy
        .hold_next_read_matching(
            exact_range("bytes=0-9"),
            DelayedS3HoldMode::AfterBodyPrefix { bytes: 3 },
        )
        .expect("arm streaming hold");
    let url = format!("{}/bucket/data/file.parquet", proxy.endpoint());
    let worker = thread::spawn(move || {
        let mut response = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .expect("client")
            .get(url)
            .header(header::AUTHORIZATION, SIGNED)
            .header(header::RANGE, "bytes=0-9")
            .send()
            .expect("GET");
        let mut prefix = [0_u8; 3];
        response.read_exact(&mut prefix).expect("read prefix");
        assert_eq!(&prefix, b"abc");
        drop(response);
    });
    hold.wait_until_prefix_queued(Duration::from_secs(2))
        .expect("prefix queued");
    worker.join().expect("worker");
    hold.wait_until_body_closed(Duration::from_secs(2))
        .expect("body close observed");
    assert!(
        hold.wait_until_forwarded(Duration::from_millis(20))
            .is_err()
    );
    let events = proxy.event_log();
    assert!(
        events
            .iter()
            .any(|event| event.kind == DelayedS3EventKind::BodyPrefixQueued && event.bytes == 3)
    );
    assert!(
        events
            .iter()
            .any(|event| event.kind == DelayedS3EventKind::BodyClosed)
    );
    assert!(
        !events
            .iter()
            .any(|event| event.kind == DelayedS3EventKind::BodyComplete)
    );
}

#[test]
fn streaming_prefix_release_completes_exact_body() {
    use std::io::Read;
    let (_upstream, proxy) = fixture_with_object(b"abcdefghij");
    let hold = proxy
        .hold_next_read_matching(
            exact_range("bytes=0-9"),
            DelayedS3HoldMode::AfterBodyPrefix { bytes: 3 },
        )
        .expect("arm streaming hold");
    let url = format!("{}/bucket/data/file.parquet", proxy.endpoint());
    let worker = thread::spawn(move || {
        let mut response = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .expect("client")
            .get(url)
            .header(header::AUTHORIZATION, SIGNED)
            .header(header::RANGE, "bytes=0-9")
            .send()
            .expect("GET");
        let mut prefix = [0_u8; 3];
        response.read_exact(&mut prefix).expect("read prefix");
        let mut tail = Vec::new();
        response.read_to_end(&mut tail).expect("read tail");
        (prefix, tail)
    });
    hold.wait_until_prefix_queued(Duration::from_secs(2))
        .expect("prefix queued");
    assert!(!worker.is_finished());
    hold.release();
    let (prefix, tail) = worker.join().expect("worker");
    assert_eq!(&prefix, b"abc");
    assert_eq!(tail, b"defghij");
    hold.wait_until_forwarded(Duration::from_secs(2))
        .expect("body completed");
    assert!(
        proxy
            .event_log()
            .iter()
            .any(|event| event.kind == DelayedS3EventKind::BodyComplete && event.bytes == 10)
    );
}

#[test]
fn short_upstream_body_reports_error_and_does_not_leave_hold() {
    let (_upstream, proxy) = fixture_with_object(b"abcdefghij");
    let hold = proxy
        .hold_next_read_matching(
            exact_range("bytes=0-9"),
            DelayedS3HoldMode::AfterBodyPrefix { bytes: 11 },
        )
        .expect("arm oversized prefix");
    let url = format!("{}/bucket/data/file.parquet", proxy.endpoint());
    let response = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("client")
        .get(url)
        .header(header::AUTHORIZATION, SIGNED)
        .header(header::RANGE, "bytes=0-9")
        .send()
        .expect("GET");
    assert!(response.bytes().is_err());
    assert!(
        hold.wait_until_prefix_queued(Duration::from_millis(20))
            .is_err()
    );
    assert_eq!(proxy.snapshot().upstream_errors, 1);
    assert!(
        proxy
            .event_log()
            .iter()
            .any(|event| event.kind == DelayedS3EventKind::UpstreamError)
    );
}

#[test]
fn teardown_releases_held_request_and_joins_connection() {
    let (_upstream, proxy) = fixture_with_object(b"abcdefghij");
    let hold = proxy
        .hold_next_read_matching(exact_range("bytes=0-2"), DelayedS3HoldMode::BeforeForward)
        .expect("arm hold");
    let url = format!("{}/bucket/data/file.parquet", proxy.endpoint());
    let worker = thread::spawn(move || {
        reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .expect("client")
            .get(url)
            .header(header::AUTHORIZATION, SIGNED)
            .header(header::RANGE, "bytes=0-2")
            .send()
            .expect("GET")
            .bytes()
            .expect("body")
    });
    hold.wait_until_entered(Duration::from_secs(2))
        .expect("entered hold");
    drop(proxy);
    assert_eq!(worker.join().expect("worker"), "abc");
    hold.wait_until_forwarded(Duration::from_secs(2))
        .expect("forwarded after teardown");
}

#[test]
fn teardown_releases_streaming_body_hold_and_joins_pump() {
    use std::io::Read;
    let (_upstream, proxy) = fixture_with_object(b"abcdefghij");
    let hold = proxy
        .hold_next_read_matching(
            exact_range("bytes=0-9"),
            DelayedS3HoldMode::AfterBodyPrefix { bytes: 3 },
        )
        .expect("arm streaming hold");
    let url = format!("{}/bucket/data/file.parquet", proxy.endpoint());
    let worker = thread::spawn(move || {
        let mut response = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .expect("client")
            .get(url)
            .header(header::AUTHORIZATION, SIGNED)
            .header(header::RANGE, "bytes=0-9")
            .send()
            .expect("GET");
        let mut body = Vec::new();
        response.read_to_end(&mut body).expect("body");
        body
    });
    hold.wait_until_prefix_queued(Duration::from_secs(2))
        .expect("prefix queued");
    drop(proxy);
    assert_eq!(worker.join().expect("worker"), b"abcdefghij");
    hold.wait_until_forwarded(Duration::from_secs(2))
        .expect("body forwarded after teardown");
}

#[test]
fn forwards_signed_get_and_head_with_a_real_delay() {
    let upstream = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key("test-key"))
        .expect("start upstream S3 fixture");
    upstream
        .replace_object_for_test(LoopbackS3Object {
            bucket: "bucket".to_string(),
            key: "data/file".to_string(),
            bytes: b"abcdef".to_vec(),
        })
        .expect("install object");
    let proxy = DelayedS3Proxy::start(DelayedS3Config {
        downstream: upstream.endpoint().to_string(),
        delay: Duration::from_millis(25),
    })
    .expect("start delayed proxy");
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("create client");
    let signed = "AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=must-not-log";
    let url = format!("{}/bucket/data/file", proxy.endpoint());
    let start = Instant::now();
    let get = client
        .get(&url)
        .header(header::AUTHORIZATION, signed)
        .header(header::RANGE, "bytes=2-4")
        .send()
        .expect("send signed range GET");
    assert_eq!(get.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(get.bytes().expect("read range"), "cde");
    assert!(start.elapsed() >= Duration::from_millis(25));
    let head = client
        .head(&url)
        .header(header::AUTHORIZATION, signed)
        .send()
        .expect("send signed HEAD");
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(proxy.snapshot().gets, 1);
    assert_eq!(proxy.snapshot().heads, 1);
    assert_eq!(proxy.snapshot().upstream_errors, 0);
    assert_eq!(proxy.snapshot().upstream_bytes_read, 3);
    assert_eq!(proxy.snapshot().completed_response_bytes, 3);
    assert_eq!(upstream.request_count(), 2);
}

#[test]
fn passes_writes_through_without_counting_them_as_reads() {
    let upstream = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key("test-key"))
        .expect("start upstream S3 fixture");
    let proxy = DelayedS3Proxy::start(DelayedS3Config {
        downstream: upstream.endpoint().to_string(),
        delay: Duration::ZERO,
    })
    .expect("start delayed proxy");
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("create client");
    let signed = "AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=must-not-log";
    let url = format!("{}/bucket/data/written", proxy.endpoint());
    let put = client
        .put(&url)
        .header(header::AUTHORIZATION, signed)
        .body("abcdef")
        .send()
        .expect("send signed PUT");
    assert!(put.status().is_success(), "{}", put.status());
    assert_eq!(proxy.snapshot().gets + proxy.snapshot().heads, 0);
    assert!(proxy.event_log().is_empty());
    let read = client
        .get(&url)
        .header(header::AUTHORIZATION, signed)
        .send()
        .expect("read the object back");
    assert_eq!(read.bytes().expect("read body"), "abcdef");
    assert_eq!(proxy.snapshot().upstream_errors, 0);
}

#[test]
fn holds_a_real_signed_read_until_explicit_release() {
    let upstream = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key("test-key"))
        .expect("start upstream S3 fixture");
    upstream
        .replace_object_for_test(LoopbackS3Object {
            bucket: "bucket".to_string(),
            key: "held".to_string(),
            bytes: b"real bytes".to_vec(),
        })
        .expect("install object");
    let proxy = DelayedS3Proxy::start(DelayedS3Config {
        downstream: upstream.endpoint().to_string(),
        delay: Duration::ZERO,
    })
    .expect("start proxy");
    let hold = proxy.hold_next_read().expect("arm real read hold");
    let url = format!("{}/bucket/held", proxy.endpoint());
    let request = thread::spawn(move || {
        reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .expect("create client")
            .get(url)
            .header(
                header::AUTHORIZATION,
                "AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=must-not-log",
            )
            .send()
            .expect("send signed held GET")
            .bytes()
            .expect("read held bytes")
    });
    hold.wait_until_entered(Duration::from_secs(2))
        .expect("real S3 read reached the hold");
    assert!(!request.is_finished());
    assert_eq!(upstream.request_count(), 0);
    hold.release();
    assert_eq!(request.join().expect("request thread"), "real bytes");
    assert_eq!(upstream.request_count(), 1);
}

#[test]
fn suffix_hold_skips_other_reads_and_releases_on_drop() {
    let upstream = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key("test-key"))
        .expect("start upstream S3 fixture");
    for (key, bytes) in [
        ("metadata/list.avro", b"manifest".as_slice()),
        ("data/file.parquet", b"data".as_slice()),
    ] {
        upstream
            .replace_object_for_test(LoopbackS3Object {
                bucket: "bucket".to_string(),
                key: key.to_string(),
                bytes: bytes.to_vec(),
            })
            .expect("install object");
    }
    let proxy = DelayedS3Proxy::start(DelayedS3Config {
        downstream: upstream.endpoint().to_string(),
        delay: Duration::ZERO,
    })
    .expect("start proxy");
    let hold = proxy
        .hold_next_read_with_suffix(".parquet")
        .expect("arm data read hold");
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("create client");
    let signed = "AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=must-not-log";
    let manifest = client
        .get(format!("{}/bucket/metadata/list.avro", proxy.endpoint()))
        .header(header::AUTHORIZATION, signed)
        .send()
        .expect("read nonmatching metadata");
    assert_eq!(manifest.status(), StatusCode::OK);
    assert_eq!(manifest.bytes().expect("metadata bytes"), "manifest");
    let url = format!("{}/bucket/data/file.parquet", proxy.endpoint());
    let request = thread::spawn(move || {
        reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .expect("create client")
            .get(url)
            .header(header::AUTHORIZATION, signed)
            .send()
            .expect("send held data GET")
            .bytes()
            .expect("read held data bytes")
    });
    hold.wait_until_entered(Duration::from_secs(2))
        .expect("data read reached hold");
    assert_eq!(upstream.request_count(), 1);
    drop(hold);
    assert_eq!(request.join().expect("data request thread"), "data");
    assert_eq!(upstream.request_count(), 2);
}

#[test]
fn path_suffix_hold_targets_extensionless_snapshot_metadata() {
    let upstream = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key("test-key"))
        .expect("start upstream S3 fixture");
    for (key, bytes) in [
        ("fixture.db/table/schema/schema-0", b"schema".as_slice()),
        ("fixture.db/table/snapshot/LATEST", b"16".as_slice()),
    ] {
        upstream
            .replace_object_for_test(LoopbackS3Object {
                bucket: "bucket".to_string(),
                key: key.to_string(),
                bytes: bytes.to_vec(),
            })
            .expect("install object");
    }
    let proxy = DelayedS3Proxy::start(DelayedS3Config {
        downstream: upstream.endpoint().to_string(),
        delay: Duration::ZERO,
    })
    .expect("start proxy");
    let hold = proxy
        .hold_next_read_with_path_suffix("/fixture.db/table/snapshot/LATEST")
        .expect("arm exact snapshot metadata hold");
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("create client");
    let signed = "AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=must-not-log";
    let schema = client
        .get(format!(
            "{}/bucket/fixture.db/table/schema/schema-0",
            proxy.endpoint()
        ))
        .header(header::AUTHORIZATION, signed)
        .send()
        .expect("read nonmatching schema");
    assert_eq!(schema.status(), StatusCode::OK);
    assert_eq!(schema.bytes().expect("schema bytes"), "schema");
    let url = format!(
        "{}/bucket/fixture.db/table/snapshot/LATEST",
        proxy.endpoint()
    );
    let request = thread::spawn(move || {
        reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .expect("create client")
            .get(url)
            .header(header::AUTHORIZATION, signed)
            .send()
            .expect("send held snapshot GET")
            .bytes()
            .expect("read held snapshot bytes")
    });
    hold.wait_until_entered(Duration::from_secs(2))
        .expect("snapshot metadata reached hold");
    assert_eq!(upstream.request_count(), 1);
    hold.release();
    hold.wait_until_forwarded(Duration::from_secs(2))
        .expect("held snapshot forwarding completed");
    assert_eq!(request.join().expect("snapshot request thread"), "16");
    assert_eq!(upstream.request_count(), 2);
}
