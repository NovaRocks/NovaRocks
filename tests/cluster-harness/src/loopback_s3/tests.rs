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
use std::io::{BufRead, BufReader};
use std::net::{Shutdown, TcpStream};

fn fixture() -> LoopbackS3Fixture {
    LoopbackS3Fixture::start(LoopbackS3Config::for_access_key("test-key"))
        .expect("start loopback fixture")
}

fn request(fixture: &LoopbackS3Fixture, raw: &str) -> (u16, BTreeMap<String, String>, Vec<u8>) {
    let address = fixture
        .endpoint()
        .strip_prefix("http://")
        .expect("http endpoint");
    let mut stream = TcpStream::connect(address).expect("connect fixture");
    stream.write_all(raw.as_bytes()).expect("write request");
    stream.shutdown(Shutdown::Write).expect("finish request");
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).expect("read status");
    let status = status_line
        .split_ascii_whitespace()
        .nth(1)
        .expect("status value")
        .parse()
        .expect("numeric status");
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).expect("read response header");
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.trim_end().split_once(':').expect("response header");
        headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
    }
    let content_length = headers
        .get("content-length")
        .expect("content length")
        .parse::<usize>()
        .expect("content length number");
    let mut body = vec![
        0;
        if raw.starts_with("HEAD ") {
            0
        } else {
            content_length
        }
    ];
    reader.read_exact(&mut body).expect("read response body");
    assert!(reader.fill_buf().expect("end of response").is_empty());
    (status, headers, body)
}

fn signed(method: &str, target: &str, body: &str) -> String {
    format!(
        "{method} {target} HTTP/1.1\r\nHost: loopback\r\nAuthorization: AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=must-not-log\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

#[test]
fn performs_bounded_path_style_s3_object_operations() {
    let fixture = fixture();
    let (status, _, _) = request(&fixture, &signed("PUT", "/bucket/data/file", "abcdef"));
    assert_eq!(status, 200);
    let (status, headers, body) = request(
        &fixture,
        "GET /bucket/data/file HTTP/1.1\r\nHost: loopback\r\nAuthorization: AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, Signature=must-not-log\r\nRange: bytes=2-4\r\n\r\n",
    );
    assert_eq!(status, 206);
    assert_eq!(
        headers.get("content-range").map(String::as_str),
        Some("bytes 2-4/6")
    );
    assert_eq!(body, b"cde");
    let footer =
        signed("GET", "/bucket/data/file", "").replace("\r\n\r\n", "\r\nRange: bytes=5-\r\n\r\n");
    assert_eq!(request(&fixture, &footer).2, b"f");
    let log = fixture.request_log();
    assert_eq!(log[1].endpoint_id, fixture.endpoint_id());
    assert_eq!(log[1].requested, Some((2, Some(4))));
    assert_eq!(log[1].delivered(), Some(2..5));
    assert_eq!(log[2].requested, Some((5, None)));
    assert_eq!(log[2].delivered(), Some(5..6));
    assert_eq!(log[1].object_tag(), log[2].object_tag());
    assert!(log[1].ordinal < log[2].ordinal);
    let (status, _, _) = request(&fixture, &signed("HEAD", "/bucket/data/file", ""));
    assert_eq!(status, 200);
    let (status, _, body) = request(
        &fixture,
        &signed("GET", "/bucket?list-type=2&prefix=data/", ""),
    );
    assert_eq!(status, 200);
    assert!(
        String::from_utf8(body)
            .expect("list XML")
            .contains("data/file")
    );
    let (status, _, _) = request(&fixture, &signed("DELETE", "/bucket/data/file", ""));
    assert_eq!(status, 204);
    let (status, _, _) = request(&fixture, &signed("GET", "/bucket/data/file", ""));
    assert_eq!(status, 404);
}

#[test]
fn accepts_chunked_puts_sent_with_headers_and_body_in_one_write() {
    let fixture = fixture();
    let request_text = "PUT /bucket/data/chunked HTTP/1.1\r\nHost: loopback\r\nAuthorization: AWS4-HMAC-SHA256 Credential=test-key/20260829/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=must-not-log\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n3;extension=value\r\ndef\r\n0\r\n\r\n";
    let (status, _, _) = request(&fixture, request_text);
    assert_eq!(status, 200);
    let (status, _, body) = request(&fixture, &signed("GET", "/bucket/data/chunked", ""));
    assert_eq!(status, 200);
    assert_eq!(body, b"abcdef");
}

#[test]
fn answers_a_client_that_waits_before_sending_its_body() {
    let fixture = fixture();
    let address = fixture
        .endpoint()
        .strip_prefix("http://")
        .expect("http endpoint");
    let mut stream = TcpStream::connect(address).expect("connect fixture");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("bound the wait for a missing interim response");
    stream
        .write_all(
            signed("PUT", "/bucket/data/waiting", "abcdef")
                .replacen("\r\n\r\nabcdef", "\r\nExpect: 100-continue\r\n\r\n", 1)
                .as_bytes(),
        )
        .expect("write request headers");
    let interim = b"HTTP/1.1 100 Continue\r\n\r\n";
    let mut received = vec![0; interim.len()];
    stream
        .read_exact(&mut received)
        .expect("read interim response");
    assert_eq!(received, interim);
    stream.write_all(b"abcdef").expect("write request body");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read final response");
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    let (_, _, body) = request(&fixture, &signed("GET", "/bucket/data/waiting", ""));
    assert_eq!(body, b"abcdef");
}

#[test]
fn stores_decoded_aws_chunked_content_under_a_fixed_http_length() {
    let fixture = fixture();
    let chunks = "3;chunk-signature=fixture\r\nabc\r\n0;chunk-signature=fixture\r\n\r\n";
    let fixed = signed("PUT", "/bucket/data/aws-chunked", chunks);
    let encoded_request = |decoded_length| {
        fixed.replacen(
            "\r\n\r\n",
            &format!("\r\nContent-Encoding: aws-chunked\r\nx-amz-decoded-content-length: {decoded_length}\r\n\r\n"),
            1,
        )
    };
    assert_eq!(request(&fixture, &encoded_request(4)).0, 400);
    assert_eq!(request(&fixture, &encoded_request(3)).0, 200);
    let (status, _, body) = request(&fixture, &signed("GET", "/bucket/data/aws-chunked", ""));
    assert_eq!(status, 200);
    assert_eq!(body, b"abc");
}

#[test]
fn only_accepts_expected_key_id_and_log_omits_secret_material() {
    let fixture = fixture();
    let request_text = "GET /bucket/object?X-Amz-Signature=secret-signature HTTP/1.1\r\nHost: loopback\r\nAuthorization: AWS4-HMAC-SHA256 Credential=wrong-key/20260829/us-east-1/s3/aws4_request, Signature=must-not-log\r\n\r\n";
    let (status, _, _) = request(&fixture, request_text);
    assert_eq!(status, 403);
    let log = fixture.request_log();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].credential_key_id.as_deref(), Some("wrong-key"));
    assert_eq!(log[0].path, "/bucket/object");
    let rendered = format!("{log:?}");
    assert!(!rendered.contains("secret-signature"));
    assert!(!rendered.contains("must-not-log"));
}

#[test]
fn rejects_configurations_that_remove_fixture_bounds() {
    let mut config = LoopbackS3Config::for_access_key("test-key");
    config.max_objects = 0;
    assert!(LoopbackS3Fixture::start(config).is_err());
}

#[test]
fn incomplete_response_is_not_a_successful_object_read() {
    let fixture = fixture();
    let request = ParsedRequest {
        method: "GET".into(),
        path: "/bucket/object".into(),
        headers: BTreeMap::new(),
        query: BTreeMap::new(),
        body: Vec::new(),
    };
    let response = Response {
        status: 200,
        object_range: Some(0..4096),
        headers: Vec::new(),
        body: vec![1; 4096],
    };
    // Room for the header and only the first part of the body.
    let mut buffer = [0; 256];
    assert!(
        send_and_record(
            &mut buffer.as_mut_slice(),
            &fixture.state,
            &request,
            1,
            response
        )
        .is_err()
    );
    let log = fixture.request_log();
    assert!(!log[0].complete);
    assert_eq!(log[0].bytes_written, 0);
    assert_eq!(log[0].delivered(), None);
}
